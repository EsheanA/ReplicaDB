"""Process-level tests using inherited streams or real loopback TCP sockets."""
import argparse
from contextlib import ExitStack, contextmanager
from pathlib import Path
import socket
import subprocess
import time

BINARY = Path(__file__).resolve().parents[1] / "replicadb"
HOST = "127.0.0.1"


def check(actual, expected):
    if actual != expected:
        raise AssertionError(f"expected {str(expected)[:160]}, got {str(actual)[:160]}")


def wait_until(get, predicate, timeout=8):
    deadline = time.monotonic() + timeout
    while True:
        value = get()
        if predicate(value):
            return value
        if time.monotonic() >= deadline:
            raise AssertionError(f"timed out, last value {value}")
        time.sleep(0.001)


class Client:
    def __init__(self, sock, stack):
        self.sock = stack.enter_context(sock)
        sock.settimeout(8)
        self.reader = stack.enter_context(sock.makefile("rb"))

    def read(self):
        raw = self.reader.readline()
        if not raw:
            raise EOFError("connection closed")
        return raw.decode().rstrip("\n")

    def batch(self, lines):
        lines = list(lines)
        self.sock.sendall("".join(line + "\n" for line in lines).encode())
        return [self.read() for _ in lines]

    def cmd(self, line):
        return self.batch([line])[0]

    def info(self):
        return dict(t.split("=") for t in self.cmd("INFO").split())

    def wait(self, **wanted):
        return wait_until(self.info, lambda d: all(d[k] == str(v) for k, v in wanted.items()))


def stop(proc):
    if proc.poll() is not None:
        raise AssertionError(f"database exited early with code {proc.returncode}")
    proc.terminate()
    proc.wait(timeout=5)


def launch(stack, args, sockets=()):
    proc = subprocess.Popen([BINARY, *map(str, args)], pass_fds=[s.fileno() for s in sockets])
    stack.callback(stop, proc)
    for sock in sockets:
        sock.close()
    return proc


def pair(stack):
    a, b = socket.socketpair()
    return stack.enter_context(a), stack.enter_context(b)


def inherited(stack, upstream=(), clients=(), capacity=16384):
    local, remote = pair(stack)
    args = ["--backlog", capacity]
    for sock in [remote, *clients]:
        args.extend(["--client-fd", sock.fileno()])
    for sock in upstream:
        args.extend(["--upstream-fd", sock.fileno()])
    launch(stack, args, [remote, *clients, *upstream])
    return Client(local, stack)


def tcp_node(stack, primary=None, capacity=16384):
    with socket.socket() as tmp:
        tmp.bind((HOST, 0))
        port = tmp.getsockname()[1]
    args = ["--port", port, "--backlog", capacity]
    if primary:
        args.extend(["--replica-of", primary])
    proc = launch(stack, args)

    def connect():
        if proc.poll() is not None:
            raise RuntimeError("node failed to start")
        try:
            return socket.create_connection((HOST, port), timeout=1)
        except ConnectionRefusedError:
            return None

    return Client(wait_until(connect, bool), stack), port


@contextmanager
def cluster(tcp, capacity=16384):
    with ExitStack() as stack:
        if tcp:
            p, port = tcp_node(stack, capacity=capacity)
            a, _ = tcp_node(stack, port)
            b, _ = tcp_node(stack, port)
        else:
            # Each reconnect consumes a fresh stream and repeats the handshake.
            links = [pair(stack) for _ in range(5)]
            p = inherited(stack, clients=[x for x, _ in links], capacity=capacity)
            a = inherited(stack, upstream=[links[0][1]])
            b = inherited(stack, upstream=[y for _, y in links[1:]])
        for follower in (a, b):
            follower.wait(state="live", full=1)
        p.wait(replicas=2, max_lag=0)
        yield p, a, b


def verify(nodes, expected):
    queries = ["GET " + k for k in expected]
    results = ["VALUE " + v for v in expected.values()]
    for client in nodes:
        check(client.cmd("SIZE"), str(len(expected)))
        for start in range(0, len(queries), 512):
            check(client.batch(queries[start:start+512]), results[start:start+512])


def outage(tcp):
    with cluster(tcp) as nodes:
        p, a, b = nodes
        check(p.cmd("SET old value"), "OK")
        b.wait(seq=1)
        check(b.cmd("PAUSE"), "OK")
        p.wait(replicas=1)
        expected = {f"player:{i}": str(i * 7) for i in range(9999)}
        ops = ["DEL old"] + [f"SET {k} {v}" for k, v in expected.items()]
        begin = time.perf_counter()
        for start in range(0, len(ops), 500):
            replies = p.batch(ops[start:start+500])
            check(replies, (["1"] + ["OK"] * 499) if start == 0 else ["OK"] * 500)
        elapsed = time.perf_counter() - begin
        a.wait(seq=10001)
        check(b.info()["seq"], "1")
        check(b.cmd("GET old"), "VALUE value")
        print(f"Primary accepted 10,000 writes in {elapsed*1000:.2f} ms. "
              "Live replica at 10001, paused replica at 1.")
        begin = time.perf_counter()
        check(b.cmd("RESUME"), "OK")
        b.wait(state="live", seq=10001, partial=1, replayed=10000, full=1)
        p.wait(replicas=2, max_lag=0, replayed=10000)
        print(f"Replayed 10,000 operations and observed both ACKs in "
              f"{(time.perf_counter()-begin)*1000:.2f} ms including reconnect.")
        verify(nodes, expected)
        for client in nodes:
            check(client.cmd("GET old"), "NIL")
        print("PASS  9,999 exact key/value pairs and one deletion verified on all three nodes")


def boundaries(tcp):
    with cluster(tcp, capacity=4) as nodes:
        p, a, b = nodes
        p.sock.sendall(b"SE")
        check(p.batch(["T x 1", "SET x 2", "GET x", "DEL missing", "SET x"]),
              ["OK", "OK", "VALUE 2", "0", "ERR command"])
        check(a.cmd("SET x bad"), "ERR read-only")
        check(b.cmd("DEL x"), "ERR read-only")
        b.wait(seq=3)
        for i, count in enumerate((4, 5, 0)):
            check(b.cmd("PAUSE"), "OK")
            p.wait(replicas=1)
            check(p.batch(f"SET x {v}" for v in range(count)), ["OK"] * count)
            check(b.cmd("RESUME"), "OK")
            b.wait(state="live", seq=p.info()["seq"], partial=(1, 1, 2)[i],
                   full=(1, 2, 2)[i], replayed=4)
            p.wait(replicas=2, max_lag=0)
        verify(nodes, {"x": "4"})
        print("PASS  framing, read-only enforcement, ring wrap, overflow and empty replay")


def interrupted():
    with ExitStack() as stack:
        links = [pair(stack) for _ in range(4)]
        b = inherited(stack, upstream=[y for _, y in links])
        first, second, third, fourth = [Client(x, stack) for x, _ in links]
        check(first.read(), "SYNC - 0")
        first.sock.sendall(b"FULL first 9 1\nROW old 42\nEND\n")
        check(first.read(), "ACK 9")
        first.sock.sendall(b"OP 11 DEL old\n")
        check(second.read(), "SYNC first 9")
        second.sock.sendall(b"FULL new 1 2\nROW new 7\n")
        b.wait(state="snapshot")
        check(b.cmd("GET old"), "VALUE 42")
        check(b.cmd("GET new"), "NIL")
        second.sock.shutdown(socket.SHUT_RDWR)
        check(third.read(), "SYNC first 9")
        third.sock.sendall(b"FULL new 1 2\nROW new 7\nEND\n")
        check(fourth.read(), "SYNC first 9")
        fourth.sock.sendall(b"FULL new 1 1\nROW new 7\nEND\nOP 2 SET live 8\n")
        b.wait(state="live", epoch="new", seq=2)
        verify([b], {"new": "7", "live": "8"})
        print("PASS  sequence gap, interrupted snapshot, wrong row count and epoch change")


def bootstrap():
    with ExitStack() as stack:
        left, right = pair(stack)
        right.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4096)
        p = inherited(stack, clients=[right])
        follower = Client(left, stack)
        value = "a" * 1000
        check(p.batch(f"SET k{i} {value}" for i in range(300)), ["OK"] * 300)
        follower.sock.sendall(b"SYNC other 299\n")
        header = follower.read().split()
        check(header, ["FULL", p.info()["epoch"], "300", "300"])
        check(p.cmd("SET later yes"), "OK")
        check({follower.read() for _ in range(300)}, {f"ROW k{i} {value}" for i in range(300)})
        check(follower.read(), "END")
        check(follower.read(), "OP 301 SET later yes")
        print("PASS  snapshot ordering across partial sends and a concurrent live write")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--tcp", action="store_true")
    parser.add_argument("--demo", action="store_true")
    args = parser.parse_args()
    print("Transport:", "loopback TCP" if args.tcp else "local socket pairs")
    outage(args.tcp)
    if not args.demo:
        boundaries(args.tcp)
        if not args.tcp:
            interrupted()
            bootstrap()
