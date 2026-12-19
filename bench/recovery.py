"""Compare retained history and snapshot recovery with identical writes."""
import argparse
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tests"))
from integration import check, cluster, verify


def update(p, expected, count, version):
    for start in range(0, count, 500):
        rows = {f"player:{i}": f"{version}-{i:032d}"
                for i in range(start, min(start + 500, count))}
        expected.update(rows)
        check(p.batch(f"SET {k} {v}" for k, v in rows.items()), ["OK"] * len(rows))


def trial(tcp, missed, replay):
    # One entry separates these capacities. Only one retains the entire gap.
    with cluster(tcp, capacity=missed if replay else missed - 1) as nodes:
        p, a, b = nodes
        expected = {}
        update(p, expected, 50000, "before")
        p.wait(replicas=2, max_lag=0)
        b.wait(seq=50000)
        check(b.cmd("PAUSE"), "OK")
        p.wait(replicas=1)
        update(p, expected, missed, "after")
        a.wait(seq=50000 + missed)
        p.wait(replicas=1, max_lag=0)
        check(b.info()["seq"], "50000")
        start = time.perf_counter_ns()
        check(b.cmd("RESUME"), "OK")
        p.wait(replicas=2, max_lag=0)
        elapsed_ms = (time.perf_counter_ns() - start) / 1e6
        b.wait(state="live", seq=50000 + missed, partial=int(replay),
               full=1 if replay else 2, replayed=missed if replay else 0)
        verify([b], expected)
        return elapsed_ms


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--tcp", action="store_true")
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    print("Loopback TCP" if args.tcp else "Local socket pairs")
    print("50,000 keys | resume to primary observing both replicas at head | milliseconds")
    for missed in (1000, 10000):
        samples = {True: [], False: []}
        for i in range(args.runs):
            for replay in ([True, False] if i % 2 == 0 else [False, True]):
                samples[replay].append(trial(args.tcp, missed, replay))
        for replay, values in samples.items():
            print(f"{missed:5} missed | {'replay' if replay else 'full':6} | "
                  f"median {statistics.median(values):6.2f} |",
                  " ".join(f"{x:.2f}" for x in values), flush=True)
