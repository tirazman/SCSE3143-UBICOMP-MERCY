# Root Makefile - builds every module that has its own Makefile.
#   make                 -> all modules, resolution mode
#   make MODE=baseline   -> all modules, baseline mode
#   make sensor_node     -> one module only
#   make clean           -> remove all build folders
#
# Each member adds their folder name below. Names must match the real folders
# (and the Module column in docs/timing_table.md).
MODULES := sensor_node actuator_ctrl security_broker telemetry

# Keep only the folders that really have a Makefile (unfinished ones are skipped)
READY := $(foreach m,$(MODULES),$(if $(wildcard $(m)/Makefile),$(m)))

all: $(READY)

$(READY):
	$(MAKE) -C $@

clean:
	$(foreach m,$(READY),$(MAKE) -C $(m) clean ;)

.PHONY: all clean $(MODULES)