.DEFAULT_GOAL := all

# The bundled codec uses internal headers from the Muduo source tree.
MUDUO_SRC ?= $(HOME)/muduo
MUDUO_PREFIX ?= /usr/local
CXXFLAGS ?= -g -O0 -Wall

build_dir := .build
targets := publish_main consume_main
common_objects := $(addprefix $(build_dir)/,mq_proto.pb.o msg.pb.o codec.o)
objects := $(addprefix $(build_dir)/,$(addsuffix .o,$(targets))) $(common_objects)
client_libs := -lmuduo_net -lmuduo_base -lprotobuf -lz

.PHONY: all clean
all: $(targets)

$(targets): %: $(build_dir)/%.o $(common_objects)
	$(CXX) $(LDFLAGS) -L"$(MUDUO_PREFIX)/lib" -pthread -o $@ $^ $(client_libs) $(LDLIBS)

$(build_dir)/publish_main.o: publish_main.cpp
$(build_dir)/consume_main.o: consume_main.cpp
$(build_dir)/mq_proto.pb.o: ../mqcommon/mq_proto.pb.cc
$(build_dir)/msg.pb.o: ../mqcommon/msg.pb.cc
$(build_dir)/codec.o: ../third/codec/proto/codec.cc

$(objects): | $(build_dir)
	$(CXX) $(CPPFLAGS) -I"$(MUDUO_PREFIX)/include" -I"$(MUDUO_SRC)" $(CXXFLAGS) -std=c++17 -pthread -MMD -MP -c $< -o $@

$(build_dir):
	mkdir -p $@

clean:
	$(RM) $(targets)
	$(RM) -r $(build_dir)

-include $(objects:.o=.d)
