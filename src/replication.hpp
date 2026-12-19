#pragma once

#include "store.hpp"
#include "transport.hpp"
#include <chrono>
#include <deque>
#include <random>

class Backlog {
    std::vector<std::string> ring;
    Seq last = 0;
public:
    explicit Backlog(size_t capacity) : ring(capacity) {}
    Seq head() const { return last; }

    const std::string& append(const Words& w) {
        auto& slot = ring[last % ring.size()];
        slot = "OP " + std::to_string(++last);
        for (const auto& word : w) slot += " " + word;
        return slot;
    }

    bool covers(Seq cursor) const {
        return cursor <= last && last - cursor <= ring.size();
    }

    void replay(Seq cursor, std::string& stream) const {
        while (cursor < last) {
            stream += ring[cursor % ring.size()] + "\n";
            ++cursor;
        }
    }
};

// A primary's identity changes on every restart, even when the port is reused.
inline std::string new_epoch() {
    std::random_device rng;
    return std::to_string(rng()) + "-" + std::to_string(rng());
}

class Node final : public Transport {
    using Clock = std::chrono::steady_clock;
    enum class Phase { offline, handshake, snapshot, replay, live };

    Store db, staging;
    Backlog log;
    std::string epoch;
    std::map<int, Seq> followers;  // Last acknowledged sequence on each stream.
    Seq full_syncs = 0, partial_syncs = 0, replayed = 0;

    const bool replica;
    const int upstream_port;
    std::deque<int> streams;
    int upstream = -1;
    Phase phase = Phase::offline;
    bool paused = false;
    Clock::time_point reconnect_at{};
    std::string pending_epoch;
    Seq applied = 0, target = 0, expected_rows = 0;

    void sync(Peer& p, const Words& w) {
        Seq cursor;
        if (w.size() != 3 || !number(w[2], cursor) || !p.output.empty()) {
            p.closing = true;
            return;
        }
        // The single event loop fixes a cut at head(). Later live writes
        // queue behind this bootstrap buffer, including during partial sends.
        const auto header = epoch + " " + std::to_string(log.head());
        if (w[1] == epoch && log.covers(cursor)) {
            p.bootstrap = "CONTINUE " + header + "\n";
            log.replay(cursor, p.bootstrap);
            followers[p.fd] = cursor;
            ++partial_syncs;
            replayed += log.head() - cursor;
        } else {
            p.bootstrap = "FULL " + header + " " + std::to_string(db.size()) + "\n";
            for (const auto& [key, value] : db)
                p.bootstrap += "ROW " + key + " " + value + "\n";
            p.bootstrap += "END\n";
            followers[p.fd] = 0;
            ++full_syncs;
        }
    }

    void acknowledge(Peer& p, const Words& w) {
        auto& ack = followers.at(p.fd);
        Seq seq;
        if (w.size() != 2 || w[0] != "ACK" || !number(w[1], seq)
            || seq < ack || seq > log.head()) {
            p.closing = true;
            return;
        }
        ack = seq;
    }

    void commit(Peer& client, const Words& w) {
        // Do not wait for replica ACKs on the client's write path.
        auto result = apply_write(db, w);
        const auto& entry = log.append(w);
        for (const auto& follower : followers)
            peers.at(follower.first).send_line(entry);
        client.send_line(result);
    }

    void tick() override {
        if (!replica || paused || upstream >= 0 || Clock::now() < reconnect_at) return;
        reconnect_at = Clock::now() + std::chrono::milliseconds(200);
        if (!streams.empty()) {
            upstream = streams.front();
            streams.pop_front();
            attach(upstream);
        } else if (upstream_port) {
            upstream = dial(upstream_port);
        }
        if (upstream < 0) return;
        phase = Phase::handshake;
        peers.at(upstream).send_line("SYNC " + epoch + " " + std::to_string(applied));
    }

    void on_close(int fd) override {
        followers.erase(fd);
        if (fd != upstream) return;
        upstream = -1;
        phase = Phase::offline;
        staging.clear();
        reconnect_at = Clock::now() + std::chrono::milliseconds(200);
    }

    bool handshake(const Words& w) {
        if (w.size() < 3 || !number(w[2], target)) return false;
        if (w[0] == "FULL" && w.size() == 4 && number(w[3], expected_rows)) {
            pending_epoch = w[1];
            phase = Phase::snapshot;
            return true;
        }
        if (w[0] != "CONTINUE" || w.size() != 3 || epoch == "-"
            || w[1] != epoch || target < applied) return false;
        ++partial_syncs;
        phase = applied == target ? Phase::live : Phase::replay;
        return true;
    }

    bool install(const Words& w) {
        if (w.size() == 3 && w[0] == "ROW" && staging.size() < expected_rows)
            return staging.emplace(w[1], w[2]).second;
        if (w.size() != 1 || w[0] != "END" || staging.size() != expected_rows)
            return false;
        // Expose either the complete old view or the complete new one.
        db.swap(staging);
        staging.clear();
        epoch = pending_epoch;
        applied = target;
        ++full_syncs;
        phase = Phase::live;
        return true;
    }

    bool consume(const Words& w) {
        if (phase == Phase::handshake) return handshake(w);
        if (phase == Phase::snapshot) return install(w);
        Seq seq;
        if (w.size() < 4 || w[0] != "OP" || !number(w[1], seq)
            || seq != applied + 1) return false;
        Words op(w.begin() + 2, w.end());
        if (!mutation(op)) return false;
        apply_write(db, op);
        applied = seq;
        if (phase == Phase::replay) {
            ++replayed;
            if (applied == target) phase = Phase::live;
        }
        return true;
    }

    std::string info() const {
        std::string s = "epoch=" + epoch + " keys=" + std::to_string(db.size())
            + " full=" + std::to_string(full_syncs)
            + " partial=" + std::to_string(partial_syncs)
            + " replayed=" + std::to_string(replayed);
        if (replica) {
            const char* states[] = {"offline", "handshake", "snapshot", "replay", "live"};
            return s + " role=replica seq=" + std::to_string(applied)
                + " state=" + (paused ? "paused" : states[static_cast<int>(phase)]);
        }
        Seq max_lag = 0;
        for (const auto& f : followers)
            max_lag = std::max(max_lag, log.head() - f.second);
        return s + " role=primary seq=" + std::to_string(log.head())
            + " replicas=" + std::to_string(followers.size())
            + " max_lag=" + std::to_string(max_lag);
    }

    void on_line(Peer& p, const std::string& line) override {
        auto w = parse(line);
        if (p.fd == upstream) {
            if (!consume(w)) p.closing = true;
            else if (phase == Phase::live || phase == Phase::replay)
                p.send_line("ACK " + std::to_string(applied));
        } else if (followers.count(p.fd)) {
            acknowledge(p, w);
        } else if (!replica && !w.empty() && w[0] == "SYNC") {
            sync(p, w);
        } else if (w.size() == 1 && w[0] == "INFO") {
            p.send_line(info());
        } else if (replica && w.size() == 1 && (w[0] == "PAUSE" || w[0] == "RESUME")) {
            paused = w[0] == "PAUSE";
            if (paused && upstream >= 0) peers.at(upstream).closing = true;
            if (!paused) reconnect_at = Clock::now();  // Explicit resume skips retry backoff.
            p.send_line("OK");
        } else if (mutation(w)) {
            if (replica) p.send_line("ERR read-only");
            else commit(p, w);
        } else {
            p.send_line(lookup(db, w));
        }
    }

public:
    Node(size_t capacity, int port, std::deque<int> sockets)
        : log((port || !sockets.empty()) ? 1 : capacity),
          epoch((port || !sockets.empty()) ? "-" : new_epoch()),
          replica(port || !sockets.empty()), upstream_port(port), streams(std::move(sockets)) {}
};
