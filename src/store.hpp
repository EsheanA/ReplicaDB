#pragma once

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

using Words = std::vector<std::string>;
using Store = std::unordered_map<std::string, std::string>;
using Seq = std::uint64_t;

inline Words parse(const std::string& line) {
    for (unsigned char ch : line)
        if (ch < 32 || ch > 126) return {};
    std::istringstream input(line);
    Words words;
    for (std::string word; input >> word;) {
        words.push_back(word);
        if (words.size() > 6) return {};
    }
    return words;
}

inline bool number(const std::string& s, Seq& result) {
    auto end = s.data() + s.size();
    auto parsed = std::from_chars(s.data(), end, result);
    return parsed.ec == std::errc{} && parsed.ptr == end;
}

inline bool mutation(const Words& w) {
    return (w.size() == 3 && w[0] == "SET") || (w.size() == 2 && w[0] == "DEL");
}

inline std::string apply_write(Store& db, const Words& w) {
    if (w[0] == "DEL") return std::to_string(db.erase(w[1]));
    db[w[1]] = w[2];
    return "OK";
}

inline std::string lookup(const Store& db, const Words& w) {
    if (w.size() == 1 && w[0] == "PING") return "PONG";
    if (w.size() == 1 && w[0] == "SIZE") return std::to_string(db.size());
    if (w.size() == 2 && w[0] == "GET") {
        auto it = db.find(w[1]);
        return it == db.end() ? "NIL" : "VALUE " + it->second;
    }
    return "ERR command";
}
