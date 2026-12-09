.DEFAULT_GOAL := channeltest

# The bundled codec includes headers from the Muduo source tree.
MUDUO_SRC ?= $(HOME)/muduo
CXXFLAGS ?= -g -O0 -Wall

build_dir := .channeltest-build
objects := $(addprefix $(build_dir)/,channeltest.o mq_proto.pb.o msg.pb.o codec.o)
test_libs := -lgtest -lprotobuf -lsqlite3 -lmuduo_net -lmuduo_base -lz

.PHONY: test clean

channeltest: $(objects)
	$(CXX) $(LDFLAGS) -pthread -o $@ $^ $(test_libs) $(LDLIBS)

test: channeltest
	./channeltest $(TEST_ARGS)

$(build_dir)/channeltest.o: channeltest.cpp
$(build_dir)/mq_proto.pb.o: ../mqcommon/mq_proto.pb.cc
$(build_dir)/msg.pb.o: ../mqcommon/msg.pb.cc
$(build_dir)/codec.o: ../third/codec/proto/codec.cc

$(objects): | $(build_dir)
	$(CXX) $(CPPFLAGS) -I"$(MUDUO_SRC)" $(CXXFLAGS) -std=c++17 -pthread -MMD -MP -c $< -o $@

$(build_dir):
	mkdir -p $@

clean:
	$(RM) channeltest
	$(RM) -r $(build_dir)

-include $(objects:.o=.d)
