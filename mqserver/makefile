.DEFAULT_GOAL := all

# The bundled codec uses internal headers from the Muduo source tree.
MUDUO_SRC ?= $(HOME)/muduo
MUDUO_PREFIX ?= /usr/local
CXXFLAGS ?= -g -O0 -Wall

build_dir := .build
objects := $(addprefix $(build_dir)/,main.o mq_proto.pb.o msg.pb.o codec.o)
server_libs := -lmuduo_net -lmuduo_base -lprotobuf -lsqlite3 -lz

.PHONY: all clean
all: main

main: $(objects)
	$(CXX) $(LDFLAGS) -L"$(MUDUO_PREFIX)/lib" -pthread -o $@ $^ $(server_libs) $(LDLIBS)

$(build_dir)/main.o: main.cpp
$(build_dir)/mq_proto.pb.o: ../mqcommon/mq_proto.pb.cc
$(build_dir)/msg.pb.o: ../mqcommon/msg.pb.cc
$(build_dir)/codec.o: ../third/codec/proto/codec.cc

$(objects): | $(build_dir)
	$(CXX) $(CPPFLAGS) -I"$(MUDUO_PREFIX)/include" -I"$(MUDUO_SRC)" $(CXXFLAGS) -std=c++17 -pthread -MMD -MP -c $< -o $@

$(build_dir):
	mkdir -p $@

clean:
	$(RM) main
	$(RM) -r $(build_dir)

-include $(objects:.o=.d)
