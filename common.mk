# common.mk - shared build rules
MODE     ?= resolution
PLATFORM ?= x86_64
CXX      := q++ -Vgcc_nto$(PLATFORM)
CXXFLAGS := -std=c++17 -D_QNX_SOURCE -Wall -Wextra -g -O2 -I../common

ifeq ($(MODE),baseline)
CXXFLAGS += -DBASELINE
endif

OUT := build/$(MODE)
BIN := $(OUT)/$(MODULE)
SRCS := $(wildcard *.cpp)

all: $(BIN)

$(BIN): $(SRCS) $(wildcard *.h) ../common/uc_mercy_ipc.h
	mkdir -p $(OUT)
	$(CXX) $(CXXFLAGS) -o $@ $(filter %.cpp,$^) $(LDLIBS)

 # type "make clean" to remove all build folders
clean:
	rm -rf build 

.PHONY: all clean