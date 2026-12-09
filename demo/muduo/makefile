CXX ?= g++
MUDUO_PREFIX ?= /usr/local
CPPFLAGS += -I$(MUDUO_PREFIX)/include
CXXFLAGS ?= -O2 -g
CXXFLAGS += -std=c++11 -Wall -Wextra -Wpedantic -pthread
LDFLAGS += -L$(MUDUO_PREFIX)/lib
LDLIBS += -lmuduo_net -lmuduo_base -pthread

.PHONY: all clean
all: server client

server: server.cpp
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(LDFLAGS) -o $@ $< $(LDLIBS)

client: client.cpp
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(LDFLAGS) -o $@ $< $(LDLIBS)

clean:
	$(RM) server client
