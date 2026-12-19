#pragma once

#include <arpa/inet.h>
#include <cerrno>
#include <csignal>
#include <fcntl.h>
#include <map>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <system_error>
#include <unistd.h>
#include <vector>

struct Peer {
    int fd;
    bool connecting = false;
    bool closing = false;
    std::string input, bootstrap, output;
    size_t sent = 0;

    explicit Peer(int socket) : fd(socket) {}
    ~Peer() { close(fd); }
    Peer(const Peer&) = delete;

    void send_line(const std::string& line) {
        if (closing) return;
        if (output.size() + line.size() + 1 > 4 * 1024 * 1024) {
            closing = true;  // Disconnect slow readers instead of growing forever.
            return;
        }
        output += line;
        output += '\n';
    }
};

class Transport {
    int listener = -1;
    static void check(int rc, const char* what) {
        if (rc < 0) throw std::system_error(errno, std::generic_category(), what);
    }

    static sockaddr_in loopback(int port) {
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(port);
        return addr;
    }

    static void nonblocking(int fd) {
        int flags = fcntl(fd, F_GETFL);
        check(flags, "get flags");
        check(fcntl(fd, F_SETFL, flags | O_NONBLOCK), "set nonblocking");
    }

    static bool retry() {
        return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR;
    }

    void receive(Peer& p) {
        char chunk[16384];
        auto n = recv(p.fd, chunk, sizeof(chunk), 0);
        if (n <= 0) {
            if (n == 0 || !retry()) p.closing = true;
            return;
        }
        p.input.append(chunk, n);
        size_t start = 0;
        while (!p.closing) {
            auto end = p.input.find('\n', start);
            if (end == std::string::npos) break;
            if (end - start > 4096) { p.closing = true; return; }
            on_line(p, p.input.substr(start, end - start));
            start = end + 1;
        }
        p.input.erase(0, start);
        if (p.input.size() > 4096) p.closing = true;
    }

    static void flush(Peer& p) {
        auto& buffer = p.bootstrap.empty() ? p.output : p.bootstrap;
        const auto left = buffer.size() - p.sent;
        auto n = send(p.fd, buffer.data() + p.sent, left, 0);
        if (n <= 0) {
            if (n == 0 || !retry()) p.closing = true;
            return;
        }
        p.sent += n;
        if (p.sent == buffer.size()) {
            std::string{}.swap(buffer);
            p.sent = 0;
        } else if (p.sent >= 65536 && &buffer == &p.output) {
            buffer.erase(0, p.sent);
            p.sent = 0;
        }
    }

    void process(Peer& p, short events) {
        if (events & (POLLERR | POLLNVAL)) { p.closing = true; return; }
        if (p.connecting) {
            int error = 0;
            socklen_t len = sizeof(error);
            if (getsockopt(p.fd, SOL_SOCKET, SO_ERROR, &error, &len) || error) {
                p.closing = true;
                return;
            }
            p.connecting = false;
        }
        if (events & (POLLIN | POLLHUP)) receive(p);
        if (!p.closing && (events & POLLOUT)) flush(p);
    }

protected:
    std::map<int, Peer> peers;
    virtual void on_line(Peer&, const std::string&) = 0;
    virtual void on_close(int) = 0;
    virtual void tick() = 0;

    // Nonblocking connect. The event loop checks SO_ERROR before sending.
    int dial(int port) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) return -1;
        nonblocking(fd);
        auto addr = loopback(port);
        int rc = connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        if (rc < 0 && errno != EINPROGRESS) { close(fd); return -1; }
        attach(fd).connecting = rc != 0;
        return fd;
    }

public:
    virtual ~Transport() { if (listener >= 0) close(listener); }
    Peer& attach(int fd) {
        nonblocking(fd);
        return peers.try_emplace(fd, fd).first->second;
    }

    void listen_on(int port) {
        auto addr = loopback(port);
        listener = socket(AF_INET, SOCK_STREAM, 0);
        check(listener, "socket");
        nonblocking(listener);
        int yes = 1;
        check(setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)), "reuse");
        check(bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), "bind");
        check(listen(listener, 128), "listen");
    }

    void run() {
        std::signal(SIGPIPE, SIG_IGN);
        for (;;) {
            tick();
            std::vector<pollfd> fds{{listener, POLLIN, 0}};
            for (auto& [fd, p] : peers) {
                short events = POLLIN;
                if (p.connecting || !p.output.empty() || !p.bootstrap.empty())
                    events |= POLLOUT;
                fds.push_back({fd, events, 0});
            }
            int ready = poll(fds.data(), fds.size(), 50);
            if (ready < 0 && errno == EINTR) continue;
            check(ready, "poll");
            if (fds[0].revents & POLLIN) {
                int fd = accept(listener, nullptr, nullptr);
                if (fd >= 0) attach(fd);
                else if (!retry()) check(fd, "accept");
            }
            for (size_t i = 1; i < fds.size(); ++i) {
                auto& p = peers.at(fds[i].fd);
                if (fds[i].revents && !p.closing) process(p, fds[i].revents);
            }
            for (auto it = peers.begin(); it != peers.end();) {
                if (!it->second.closing) { ++it; continue; }
                on_close(it->first);
                it = peers.erase(it);
            }
        }
    }
};
