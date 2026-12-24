# 独立于 umdk 源码树编译，只依赖已安装的 umdk-urma 头文件和 liburma
#   默认头文件:  /usr/include/ub/umdk/urma   (umdk rpm/make install 的安装位置)
#   默认库:      /usr/lib64/liburma.so
# 用源码树头文件编译:  make URMA_INC="-I<umdk>/src/urma/lib/urma/core/include"
# 指定库目录:          make URMA_LIB=-L/path/to/lib
#
# RDMA 版（同一份源码，只依赖 libibverbs）:  make rdma  -> rdma_read_qps
#   头文件/库不在默认位置:  make rdma IBV_INC=-I/path/include IBV_LIB=-L/path/lib

CC       ?= gcc
URMA_INC ?= -I/usr/include/ub/umdk/urma
URMA_LIB ?= -L/usr/lib64
IBV_INC  ?=
IBV_LIB  ?=
ARCH     := $(shell uname -m)
ifeq ($(ARCH),aarch64)
  MARCH ?= -mcpu=native
else
  MARCH ?= -march=native
endif

CFLAGS  ?= -O3 $(MARCH) -std=gnu11 -Wall -Wextra -Wno-unused-parameter -Wno-missing-field-initializers
LDFLAGS ?=
LIBS     = $(URMA_LIB) -lurma -lpthread

TARGET = urma_read_qps
RDMA_TARGET = rdma_read_qps

all: $(TARGET)

rdma: $(RDMA_TARGET)

both: all rdma

$(TARGET): urma_read_qps.c
	$(CC) $(CFLAGS) $(URMA_INC) -o $@ $< $(LDFLAGS) $(LIBS)

$(RDMA_TARGET): urma_read_qps.c
	$(CC) $(CFLAGS) -DUSE_RDMA $(IBV_INC) -o $@ $< $(LDFLAGS) $(IBV_LIB) -libverbs -lpthread

clean:
	rm -f $(TARGET) $(RDMA_TARGET)

# 每次都重新编译：避免残留的同名空文件或 git/scp 后时间戳相同，导致 make 误以为已是最新
.PHONY: all rdma both clean $(TARGET) $(RDMA_TARGET)
.DELETE_ON_ERROR:
