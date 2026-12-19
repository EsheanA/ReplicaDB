#include "replication.hpp"
#include <iostream>

int main(int argc, char** argv) try {
    int port = 0, upstream = 0;
    size_t capacity = 16384;
    std::vector<int> clients;
    std::deque<int> streams;
    for (int i = 1; i < argc; i += 2) {
        std::string flag(argv[i]);
        Seq n;
        if (i + 1 == argc || !number(argv[i+1], n) || !n || n > 1000000)
            throw std::invalid_argument("invalid argument for " + flag);
        if (flag == "--port" && n <= 65535) port = static_cast<int>(n);
        else if (flag == "--replica-of" && n <= 65535) upstream = static_cast<int>(n);
        else if (flag == "--backlog") capacity = n;
        else if (flag == "--client-fd") clients.push_back(static_cast<int>(n));
        else if (flag == "--upstream-fd") streams.push_back(static_cast<int>(n));
        else throw std::invalid_argument("invalid option or range: " + flag);
    }
    if ((!port && clients.empty()) || (port && port == upstream))
        throw std::invalid_argument("use --port PORT [--replica-of PRIMARY_PORT] [--backlog N]");
    Node node(capacity, upstream, std::move(streams));
    if (port) node.listen_on(port);
    for (int fd : clients) node.attach(fd);
    node.run();
} catch (const std::exception& e) {
    std::cerr << "replicadb: " << e.what() << '\n';
    return 1;
}
