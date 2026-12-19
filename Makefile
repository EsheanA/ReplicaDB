CXX ?= c++
CXXFLAGS ?= -O2 -std=c++17 -Wall -Wextra -Wpedantic
PYTHON ?= python3

replicadb: src/main.cpp src/*.hpp
	$(CXX) $(CXXFLAGS) $< -o $@
