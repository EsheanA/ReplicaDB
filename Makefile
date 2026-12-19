CXX ?= c++
CXXFLAGS ?= -O2 -std=c++17 -Wall -Wextra -Wpedantic
PYTHON ?= python3

replicadb: src/main.cpp src/*.hpp
	$(CXX) $(CXXFLAGS) $< -o $@

.PHONY: test test-tcp demo clean
test: replicadb
	$(PYTHON) tests/integration.py

test-tcp: replicadb
	$(PYTHON) tests/integration.py --tcp

demo: replicadb
	$(PYTHON) tests/integration.py --demo

clean:
	rm -f replicadb

.PHONY: bench
bench: replicadb
	$(PYTHON) bench/recovery.py
