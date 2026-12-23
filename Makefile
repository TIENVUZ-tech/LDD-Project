obj-m := sbpipe.o
sbpipe-y := src/sbpipe.o

KDIR ?= $(if $(wildcard $(HOME)/linux-5.15.163/Makefile),$(HOME)/linux-5.15.163,/lib/modules/$(shell uname -r)/build)
PWD := $(shell pwd)
KCC ?= $(if $(shell command -v gcc-12 2>/dev/null),gcc-12,gcc)

ifeq ($(BUG_NOLOCK),1)
ccflags-y += -DSBPIPE_BUG_NOLOCK
endif

CFLAGS := -std=c11 -D_POSIX_C_SOURCE=200809L -D_DEFAULT_SOURCE -O2 \
          -Wall -Wextra -Wshadow -Wconversion -Wsign-conversion \
          -Wstrict-prototypes -Wmissing-prototypes -Wundef -Wformat=2 -Werror -pthread

all: module tests

module:
	$(MAKE) -C $(KDIR) M=$(PWD) CC=$(KCC) modules

tests: tests/test_sbpipe tests/stress_sbpipe

tests/%: tests/%.c tests/sbpipe_test_common.h
	$(CC) $(CFLAGS) -o $@ $<

clean:
	$(MAKE) -C $(KDIR) M=$(PWD) clean
	rm -f tests/test_sbpipe tests/stress_sbpipe

.PHONY: all module tests clean
