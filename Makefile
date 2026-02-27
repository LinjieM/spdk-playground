# Build run-microbench.c against SPDK under ~/spdk

SPDK_ROOT_DIR ?= $(abspath $(HOME)/spdk)

APP = run-microbench

# Optional local compile flags
CFLAGS += -O2 -g

include $(SPDK_ROOT_DIR)/mk/nvme.libtest.mk
