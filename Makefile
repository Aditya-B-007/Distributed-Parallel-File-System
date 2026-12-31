CXX := clang++
CXXFLAGS := -std=c++17 -O2 -Wall -Wextra -pthread -Iinclude
LDFLAGS := -pthread

LIB_SRCS := src/pfs_crypto.cpp src/pfs_crush.cpp src/pfs_rpc.cpp src/pfs_client.cpp
LIB_OBJS := $(LIB_SRCS:.cpp=.o)

DAEMON_SRCS := src/pfs_crypto.cpp src/pfs_crush.cpp src/pfs_rpc.cpp src/pfs_daemon.cpp src/daemon_main.cpp
DAEMON_OBJS := $(DAEMON_SRCS:.cpp=.o)

TEST_SRCS := src/pfs_crypto.cpp src/pfs_crush.cpp src/pfs_rpc.cpp src/pfs_daemon.cpp src/pfs_client.cpp tests/integration_test.cpp
TEST_OBJS := $(TEST_SRCS:.cpp=.o)

UNAME_S := $(shell uname -s)
ifeq ($(UNAME_S),Darwin)
  SHARED_LIB := libpfs.dylib
  SHARED_FLAGS := -dynamiclib -fPIC
else
  SHARED_LIB := libpfs.so
  SHARED_FLAGS := -shared -fPIC
endif

.PHONY: all clean test

all: build/$(SHARED_LIB) build/pfs_daemon

build:
	mkdir -p build

build/$(SHARED_LIB): build $(LIB_SRCS)
	$(CXX) $(CXXFLAGS) $(SHARED_FLAGS) $(LIB_SRCS) -o $@ $(LDFLAGS)

build/pfs_daemon: build $(DAEMON_SRCS)
	$(CXX) $(CXXFLAGS) $(DAEMON_SRCS) -o $@ $(LDFLAGS)

build/integration_test: build $(TEST_SRCS)
	$(CXX) $(CXXFLAGS) $(TEST_SRCS) -o $@ $(LDFLAGS)

test: build/integration_test
	./build/integration_test

clean:
	rm -rf build
