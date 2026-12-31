SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
export V_C_ERROR_BUG_REPORT_DISABLED := 1

# Verified compiler baseline is pinned in .v-version and tools/v-commit.
# If bootstrapping a local compiler archive under .toolchain/v, verify its
# SHA-256 before extraction and remove .toolchain/v/AGENTS.md after unzipping.
V ?= $(or $(wildcard .toolchain/v/v),$(shell command -v v))
VLINT ?= $(shell command -v vlint)
DRIFT ?= $(shell command -v drift)
COUNTERGREEN_RUNNER ?= v-hermetic
VERSION := $(shell sed -n "s/^[[:space:]]*version: '\(.*\)'[[:space:]]*$$/\1/p" v.mod)
EPOCH := $(shell git log -1 --format=%ct 2>/dev/null || date +%s)
OUT ?= .build/dist
BIN ?=
MODULE_DIRS := clock merkle replica
FMT_TARGETS := $(wildcard *.v) $(MODULE_DIRS) examples
VMOD_ROOT := $(CURDIR)/.build/vmodules
VMODULES_PATH := $(VMOD_ROOT):$(shell dirname '$(CURDIR)'):$(HOME)/.vmodules
TSAN_TESTS := clock/clock_test.v merkle/merkle_test.v syncdata_test.v replica/replica_test.v

COVERAGE_FILES := changeset.v clock/clock.v clock/dvv.v clock/hlc.v conflict.v crdt.v \
	delta_interval.v merkle/batch.v merkle/journal.v merkle/merkle.v merkle/subtree.v \
	replica/log.v replica/membership.v replica/raft.v replica/sim.v snapshot.v syncdata.v

.PHONY: vmod-shim check check-imports check-docs ext-probe restart-check test coverage fmt vet lsan tsan lint drift-check drift-gate bridge-provenance countergreen package clean

vmod-shim:
	@mkdir -p '$(VMOD_ROOT)'
	@ln -sfn '$(CURDIR)' '$(VMOD_ROOT)/syncdata'

check-imports:
	python3 tools/check_imports.py

restart-check: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/restart_check/driver.py

check-docs: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/check_docs.py --check-snippets

test: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/test.py

coverage: vmod-shim
	rm -rf -- .build/cover
	mkdir -p .build/cover
	VMODULES='$(VMODULES_PATH)' '$(V)' -coverage .build/cover test ./*_test.v $(MODULE_DIRS)
	'$(V)' cover --json .build/cover/report.json .build/cover
	@set --; for file in $(COVERAGE_FILES); do \
		path=$$(realpath -e -- "$$file") || exit 1; set -- "$$@" --expect "$$path"; \
	done; python3 tools/check_v_coverage.py .build/cover/report.json --fail-under 75 "$$@"

fmt:
	'$(V)' fmt -verify $(FMT_TARGETS)

vet: vmod-shim
	V='$(V)' VMODULES='$(VMODULES_PATH)' python3 tools/test.py --vet-only
	@shopt -s nullglob; dtests=(tools/drift/tests/*_test.v); \
	for f in "$${dtests[@]}"; do \
		out=$$(VMODULES='$(VMODULES_PATH):$(CURDIR)/tools/drift/bridges' '$(V)' vet "$$f" 2>&1); \
		if [ -n "$$out" ]; then echo "$$out" >&2; exit 1; fi; \
	done

# Compile and run every module test binary (from the canonical test.py manifest)
# AND public example directly under -gc none + ASan/LSan/UBSan without
# instrumenting vtest.
lsan: vmod-shim
	@mkdir -p .build/lsan
	@mapfile -t test_files < <(python3 tools/test.py --list); \
	if [ "$${#test_files[@]}" -eq 0 ]; then echo "no *_test.v files found" >&2; exit 1; fi; \
	for f in "$${test_files[@]}"; do \
		slug="$${f%.v}"; \
		slug="$${slug//\//_}"; \
		out=".build/lsan/$$slug"; \
		echo "[lsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -skip-running -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$out" "$$f"; \
		ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 \
		UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$out"; \
	done
	@shopt -s nullglob; examples=(examples/*/main.v); \
	if [ "$${#examples[@]}" -eq 0 ]; then echo "no examples/*/main.v files found" >&2; exit 1; fi; \
	for f in "$${examples[@]}"; do \
		dir="$${f%/main.v}"; \
		out=".build/lsan/$${dir//\//_}"; \
		echo "[lsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$out" "$$dir"; \
		ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 \
		UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$out" >/dev/null; \
	done

# Run concurrent suites spawning threads under -gc none + GCC ThreadSanitizer.
# Disable ASLR for GCC TSan's shadow memory mapping.
tsan: vmod-shim
	@mkdir -p .build/tsan
	@for f in $(TSAN_TESTS); do \
		slug="$${f%.v}"; \
		slug="$${slug//\//_}"; \
		out=".build/tsan/$$slug"; \
		echo "[tsan] $$f"; \
		VMODULES='$(VMODULES_PATH)' '$(V)' -nocache -skip-running -gc none -cc gcc -cflags '-O0 -fsanitize=thread' -o "$$out" "$$f"; \
		TSAN_OPTIONS=halt_on_error=1 setarch "$$(uname -m)" -R "$$out"; \
	done

# Verify external VMODULES consumer can import syncdata + all 3 submodules,
# compile cleanly under default GC, -no-skip-unused, and -gc none + ASan/LSan/UBSan.
ext-probe: vmod-shim
	@tmp='$(CURDIR)/.build/ext-probe.'$$$$; mkdir "$$tmp"; \
	trap 'rm -rf "$$tmp"' EXIT; \
	printf 'module main\nimport base.context as bctx\nimport base.errors\nimport storage.journal\nimport syncdata\nimport syncdata.clock\nimport syncdata.merkle\nimport syncdata.replica\nfn run_probe() ! {\n\tassert syncdata.version == "$(VERSION)"\n\tr1 := clock.new_replica_id(1)!\n\tr2 := clock.new_replica_id(2)!\n\tmut vc1 := clock.new_vector_clock(clock.VectorClockConfig{ max_replicas: 8, max_counter: 1000 })!\n\tdefer { vc1.destroy() }\n\tmut vc2 := clock.new_vector_clock(clock.VectorClockConfig{ max_replicas: 8, max_counter: 1000 })!\n\tdefer { vc2.destroy() }\n\t_ = vc1.increment(r1)!\n\t_ = vc2.increment(r2)!\n\tassert vc1.compare(&vc2)! == .concurrent\n\tvc1.merge(&vc2)!\n\tassert vc1.compare(&vc2)! == .happens_after\n\tmut mt := merkle.new_merkle_tree(merkle.MerkleTreeConfig{\n\t\tschema_version:  1\n\t\tdomain_tag:      "probe.v1"\n\t\tmax_entries:     16\n\t\tmax_key_bytes:   64\n\t\tmax_value_bytes: 128\n\t})!\n\tdefer { mt.destroy() }\n\tk := [u8(`k`), `1`]\n\tdefer { unsafe { k.free() } }\n\tv := [u8(`v`), `1`]\n\tdefer { unsafe { v.free() } }\n\titems := [merkle.BatchPutItem{ key: k, value: v }]\n\tdefer { unsafe { items.free() } }\n\t_ = mt.put_batch(items)!\n\tmut sub := mt.export_subtree(merkle.root_subtree_prefix(), merkle.SubtreeLimits{ max_depth: 2, max_nodes: 8, max_key_bytes: 64, max_total_bytes: 4096 })!\n\tdefer { sub.destroy() }\n\tmut sdiff := mt.diff_subtree(&sub)!\n\tdefer { sdiff.destroy() }\n\tassert sdiff.is_equal()\n\tmut pr := mt.prove(k)!\n\tdefer { pr.destroy() }\n\tmt.verify_proof(k, v, &pr)!\n\tmut gc_a := syncdata.new_gcounter(r1, syncdata.CounterConfig{ max_replicas: 8, max_per_replica: 1000 })!\n\tdefer { gc_a.destroy() }\n\tmut gc_b := syncdata.new_gcounter(r2, syncdata.CounterConfig{ max_replicas: 8, max_per_replica: 1000 })!\n\tdefer { gc_b.destroy() }\n\tgc_a.increment(3)!\n\tgc_b.increment(5)!\n\tgc_a.merge(&gc_b)!\n\tassert gc_a.value() == 8\n\tlcfg := syncdata.LocalReplicaConfig{\n\t\tschema_version: 1, domain_tag: "probe.v1", conflict_mode: .multi_value_explicit\n\t\ttombstone_gc: .gc_after_causal_stability, provenance_overflow: .reject_when_full\n\t\tmax_keys: 16, max_replicas: 8, max_counter: 1000, max_pending_dots: 8\n\t\tmax_siblings: 4, max_key_bytes: 64, max_value_bytes: 128, max_provenance: 4\n\t}\n\tmut lr_a := syncdata.new_local_replica(r1, lcfg)!\n\tdefer { lr_a.destroy() }\n\tmut lr_b := syncdata.new_local_replica(r2, lcfg)!\n\tdefer { lr_b.destroy() }\n\tts := clock.new_hybrid_timestamp(1000, 0, r1)!\n\t_ = lr_a.put(k, v, ts)!\n\tmut ps := lr_a.pin_snapshot()!\n\tdefer { ps.destroy() }\n\tmut pg := ps.export_page(0, syncdata.PageLimits{ max_records: 8, max_bytes: 4096 })!\n\tdefer { pg.destroy() }\n\tmut stg := syncdata.new_snapshot_staging(lr_b.snapshot_decode_limits(4096)!)!\n\tdefer { stg.destroy() }\n\tstg.stage_page(&pg)!\n\t_ = lr_b.merge_staged_snapshot(&stg, lr_b.generation())!\n\tassert lr_b.key_count() == 1\n\tlr_a.enable_delta_intervals(syncdata.DeltaIntervalConfig{ max_peers: 4, max_intervals: 16, max_key_bytes: 64, overflow_policy: .evict_oldest })!\n\tlr_a.register_delta_peer(r2, lr_a.delta_interval_stats()!.head_seq)!\n\tk2 := [u8(`k`), `2`]\n\tdefer { unsafe { k2.free() } }\n\tts2 := clock.new_hybrid_timestamp(1001, 0, r1)!\n\t_ = lr_a.put(k2, v, ts2)!\n\tmut pe := lr_a.export_changeset_for_peer_since(r2, lr_b.version_vector())!\n\tdefer { pe.destroy() }\n\tassert pe.len() == 1\n\t_ = lr_b.apply_changeset(pe.changeset())!\n\tlr_a.ack_delta_peer(r2, pe.exported_seq())!\n\t_ = lr_a.compact_delta_intervals()!\n\tassert lr_b.key_count() == 2\n\tvoters := [u64(1), 2, 3]\n\tdefer { unsafe { voters.free() } }\n\tmut node := replica.new_raft_replica(replica.ReplicaConfig{\n\t\tnode_id:              1\n\t\tvoters:               voters\n\t\telection_seed:        42\n\t\trng_algorithm:        .pcg32_v1\n\t\tmax_nodes:            8\n\t\tmax_log_entries:      64\n\t\tmax_entry_bytes:      256\n\t\tmax_append_batch:     8\n\t\tmax_outbound:         32\n\t\tmax_pending_reads:    8\n\t\tmax_snapshot_bytes:   4096\n\t\telection_timeout_min: 3\n\t\telection_timeout_max: 6\n\t\theartbeat_interval:   1\n\t\tjournal:              journal.JournalConfig{\n\t\t\tdurability:       .memory_only\n\t\t\tchecksum:         .crc32c\n\t\t\trecovery:         .strict_fail\n\t\t\tmax_record_bytes: 4096\n\t\t\tmax_total_bytes:  65536\n\t\t}\n\t})!\n\tdefer { node.destroy() }\n\tst := node.status()\n\tassert st.node_id == 1 && st.role == .follower\n\tctx := bctx.background()\n\tctx.check()!\n}\nfn main() {\n\trun_probe() or {\n\t\terrors.destroy_error(err)\n\t\texit(1)\n\t}\n}\n' > "$$tmp/ext_probe.v"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -o "$$tmp/ext_gc" "$$tmp/ext_probe.v"; \
	"$$tmp/ext_gc"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -no-skip-unused -o "$$tmp/ext_nsu" "$$tmp/ext_probe.v"; \
	"$$tmp/ext_nsu"; \
	VMODULES='$(VMODULES_PATH)' '$(V)' -W -nocache -gc none -cc gcc -cflags '-O0 -fsanitize=address,leak,undefined' -o "$$tmp/ext_lsan" "$$tmp/ext_probe.v"; \
	ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 LSAN_OPTIONS=exitcode=23 UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 "$$tmp/ext_lsan"

lint:
	@test -n '$(VLINT)' || { echo 'vlint not found in PATH' >&2; exit 2; }
	'$(VLINT)' check-config --config vlint.toml .
	'$(VLINT)' --config vlint.toml --fail-on-warn --check-suppressions .

drift-check:
	@test -n '$(DRIFT)' || { echo 'drift not found in PATH' >&2; exit 2; }
	'$(DRIFT)' check .drift

drift-gate: bridge-provenance vmod-shim
	@test -n '$(DRIFT)' || { echo 'drift not found in PATH' >&2; exit 2; }
	@rm -rf .build/events .build/mut-events .build/resolved
	@mkdir -p .build/resolved .build/events .build/mut-events
	'$(DRIFT)' show .drift/contracts --as json --out .build/resolved >/dev/null
	'$(DRIFT)' mutants .drift/contracts --out .build/mutants.json >/dev/null
	VJOBS=1 VMODULES='$(VMODULES_PATH):$(CURDIR)/tools/drift/bridges' DRIFT_CLI='$(DRIFT)' \
		DRIFT_RESOLVED=.build/resolved DRIFT_EVENTS=.build/events \
		DRIFT_MUTANTS=.build/mutants.json DRIFT_MUTATION_EVENTS=.build/mut-events \
		'$(V)' -W -gc none test tools/drift/tests
	'$(DRIFT)' gate .drift/contracts --events .build/events \
		--mutants .build/mutants.json --mutation-events .build/mut-events --explain

bridge-provenance:
	sha256sum -c --quiet tools/drift/bridges/drift_v/PROVENANCE.sha256

check: check-imports check-docs ext-probe fmt vet test lsan tsan lint bridge-provenance drift-check drift-gate

countergreen: export CG_DIR_INPUT := $(COUNTERGREEN_DIR)
countergreen: export CG_CONFIG_INPUT := $(COUNTERGREEN_CONFIG)
countergreen: export CG_RUNNER_INPUT := $(COUNTERGREEN_RUNNER)
countergreen:
	@repo=$$(pwd -P); \
	for name in COUNTERGREEN_DIR COUNTERGREEN_CONFIG; do \
		case "$$name" in \
			COUNTERGREEN_DIR) input="$$CG_DIR_INPUT";; \
			COUNTERGREEN_CONFIG) input="$$CG_CONFIG_INPUT";; \
		esac; \
		if [[ -z "$$input" ]]; then echo "countergreen: $$name is required and must be outside the candidate repo" >&2; exit 2; fi; \
		if ! path=$$(realpath -e -- "$$input"); then echo "countergreen: invalid $$name: $$input" >&2; exit 2; fi; \
		case "$$path" in "$$repo"|"$$repo"/*) echo "countergreen: $$name must be outside the candidate repo" >&2; exit 2;; esac; \
		case "$$name" in COUNTERGREEN_DIR) cg_dir="$$path";; COUNTERGREEN_CONFIG) config="$$path";; esac; \
	done; \
	if ! replay=$$(realpath -e -- "$$cg_dir/scripts/review_replay.py") || \
	   [[ ! -f "$$config" || ! -f "$$replay" || "$$replay" == "$$repo/"* ]]; then \
		echo "countergreen: expected an external policy file and Countergreen replay script" >&2; exit 2; \
	fi; \
	cd -- "$$(dirname -- "$$config")"; \
	python3 -B "$$replay" $(COUNTERGREEN_ARGS) --config "$$config" \
		--runner "$$CG_RUNNER_INPUT" --repo-root "$$repo"

package:
	tools/package.sh syncdata '$(VERSION)' '$(EPOCH)' '$(OUT)' $(if $(BIN),'$(BIN)')

clean:
	rm -rf .build dist
