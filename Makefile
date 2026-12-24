.PHONY: all build-cli build-server build clean run-cli run-server lint golangci fmt vet test docs-links e2e-preflight e2e-stop ring-encryption-acceptance ci build-matrix

# One Makefile, two trees. In the development repository this file sits in hoardDB/
# and the scripts are one level up (../scripts). In the published tree
# the module is the tree root and the scripts
# are in ./scripts. SCRIPTS resolves to whichever exists; override it with
# `make SCRIPTS=...` if you keep them elsewhere. The development-only targets
# (the gate list, the doc index and audience checks, the selftests) are defined
# only when the scripts they call are present, so they simply do not exist in
# the published tree.
SCRIPTS ?= $(if $(wildcard scripts/lint-tool.sh),scripts,../scripts)
PRIVATE_TREE := $(wildcard $(SCRIPTS)/ci.sh)

BINARY_CLI   := hoarddb
BINARY_SRVR  := hoarddb-server

# Version ldflags inject the build metadata into the version package, so -v,
# the startup log and the audit header all report the same tag. A plain
# `go build` (or `go run`) leaves them at their defaults and reports devel.
VERSION_LDFLAGS := -X github.com/hoarddb/hoarddb-server/version.Version=$(shell git describe --tags --always --dirty 2>/dev/null || echo devel) \
	-X github.com/hoarddb/hoarddb-server/version.Commit=$(shell git rev-parse --short HEAD 2>/dev/null) \
	-X github.com/hoarddb/hoarddb-server/version.BuildDate=$(shell date -u +%Y-%m-%dT%H:%M:%SZ)

# scripts/lint-tool.sh bootstraps this pinned v2 binary into .ci-tools/.
# .golangci.yml is a v2-schema config, so a v1 binary a developer may already
# have on PATH fails outright ("configuration file for golangci-lint v2 with
# golangci-lint v1") rather than reporting a lint finding.
# The lint pin lives in scripts/lint-tool.sh (one source of truth) and is resolved
# through it rather than restated here. `--lint-bin` bootstraps the pinned binary
# on first use and prints its path; the recipe deliberately does NOT fall back to
# an unpinned `golangci-lint` on PATH, because that fallback is the v1-vs-v2 schema
# mismatch the pin exists to prevent — it fails with a version error that reads
# like a lint failure. Recursive `=` on purpose: a simple `:=` would run the
# bootstrap when make parses this file, for every target including `make build`.
GOLANGCI_LINT = $(shell bash $(SCRIPTS)/lint-tool.sh --lint-bin 2>/dev/null)

all: build-cli build-server

build-cli:
	go build -ldflags="$(VERSION_LDFLAGS)" -o $(BINARY_CLI) ./cmd/cli

build-server:
	go build -ldflags="$(VERSION_LDFLAGS)" -o $(BINARY_SRVR) ./cmd/server

build: all

clean:
	rm -f $(BINARY_CLI) $(BINARY_SRVR)

run-cli: build-cli
	./$(BINARY_CLI)

run-server: build-server
	./$(BINARY_SRVR)

# --- Quality gates (run before every push) ---

fmt:
	go fmt ./...

vet:
	go vet ./...

test:
	go test -timeout 30m ./...

lint: fmt vet test golangci

# The pinned linter alone, without lint's fmt/vet/test chain, for a
# host that should not run the whole suite.
golangci:
	@bin="$(GOLANGCI_LINT)"; \
	if [ -z "$$bin" ] || [ ! -x "$$bin" ]; then \
		echo "make golangci: could not resolve the pinned golangci-lint (see scripts/lint-tool.sh)." >&2; \
		echo "  Bootstrap it once with network access: bash $(SCRIPTS)/lint-tool.sh --bootstrap" >&2; \
		exit 1; \
	fi; \
	"$$bin" run

# The platform matrix alone: cross-builds
# hoarddb-server and hoarddb for linux/amd64, linux/arm64, darwin/arm64
# and darwin/amd64, asserts each artifact's architecture with `file`, and
# writes dist/checksums.txt. Useful on its own without running the full
# (slow) gate set: `make build-matrix`.
build-matrix:
	@bash $(SCRIPTS)/build-matrix.sh

# Every relative link in docs/ must resolve (30 files moved at once, once).
docs-links:
	@bash $(SCRIPTS)/docs-link-check.sh

ifneq ($(PRIVATE_TREE),)
.PHONY: ai-tables ai-tables-check perf-gate leak-lint install-path docs-fast docs-check docs-sync docs-selftest docs-audience docs-defaults docs-defaults-selftest docs-env docs-metric-names docs-metric-names-selftest docs-names docs-store-layout binary-names docs-all hygiene docker-smoke-selftest publish-tree-check export-tool-selftest ring-encryption-acceptance-selftest durability-drill durability-drill-selftest durability-powercut-drill-selftest test-shards test-shards-selftest check check-selftest vectors vectors-check bson-vectors bson-vectors-check trust-vectors trust-vectors-check routing-vectors routing-vectors-check scram-vectors scram-vectors-check bug-close-check bug-close-check-selftest changelog-check changelog-selftest spec-absent-claim-check spec-absent-claim-check-selftest cluster-fault-seeds cluster-fault-nightly cluster-fault-seeds-selftest touches-cluster touches-cluster-selftest ringroll-selftest

# The driver wire vectors (clients/handbook/testing.md section 1): regenerate
# clients/testdata/driver-vectors/v1.json: the ring vectors are built from the
# server's encoders, and a ring-mode server in this process answers the AUTH and
# PING exchanges and the connection refusals (about a minute).
# Review the diff before committing it: a payload change is a change to every
# driver. vectors-check compares without writing; go test ./cmd/gen-testvectors
# (part of `make test`) runs the same comparison. Development tree only: clients/
# is not part of the published server tree.
vectors:
	go run ./cmd/gen-testvectors -out ../clients/testdata/driver-vectors

vectors-check:
	go run ./cmd/gen-testvectors -check ../clients/testdata/driver-vectors/v1.json

# The BSON codec corpus (clients/handbook/testing.md section 1.3): bytes the
# server's own encoder writes, which the in-tree codecs of the Python and C++
# drivers are held to byte for byte. Needs no server, so it takes a second.
# go test ./cmd/gen-testvectors (part of `make test`) runs the
# same comparison as bson-vectors-check.
bson-vectors:
	go run ./cmd/gen-testvectors -bson-out ../clients/testdata/bson-vectors

bson-vectors-check:
	go run ./cmd/gen-testvectors -bson-check ../clients/testdata/bson-vectors/v1.json

# The known_servers trust corpus (clients/handbook/testing.md section 1.4): the
# rules of clients/handbook/trust.md section 4 as data, every expected value
# produced by hoardDB/transport's own known_servers code. Needs no server.
# go test ./cmd/gen-testvectors runs the same comparison as trust-vectors-check.
trust-vectors:
	go run ./cmd/gen-testvectors -trust-out ../clients/testdata/trust-vectors

trust-vectors-check:
	go run ./cmd/gen-testvectors -trust-check ../clients/testdata/trust-vectors/v1.json

# The ring routing vectors: the
# placements and frame plans of clients/testdata/driver-vectors/ring-routing.json,
# every number produced by hoardDB/storage, hoardDB/store and hoardDB/cluster and
# every plan by the routing rules every driver follows. Needs no server, and it never
# touches v1.json. go test ./cmd/gen-testvectors runs the same comparison as
# routing-vectors-check.
routing-vectors:
	go run ./cmd/gen-testvectors -routing-out ../clients/testdata/driver-vectors

routing-vectors-check:
	go run ./cmd/gen-testvectors -routing-check ../clients/testdata/driver-vectors/ring-routing.json

# The scram-argon2id login corpus: the RFC 7677 vector,
# hoardDB's Argon2id rows with their masks, and the client window, written by
# authscram with no server. TestScramVectorFileCurrent checks it in go test.
scram-vectors:
	go run ./cmd/gen-testvectors -scram-out ../clients/testdata/driver-vectors

scram-vectors-check:
	go run ./cmd/gen-testvectors -scram-check ../clients/testdata/driver-vectors/scram-argon2id.json

# --- Development tree only: the gate list and the internal doc gates ---

# The full gate set. scripts/ci.sh is the normative definition -
# this target, and .github/workflows/ci.yml, both just call it. Runnable
# with no GitHub account and no push: `cd hoardDB && make ci`.
ci:
	@bash $(SCRIPTS)/ci.sh

# The whole suite with the server package split into concurrent shards
# (scripts/test-shards.sh; a sixth of the serial wall time). Extra flags:
#   make test-shards ARGS="--race -n 4"
#   make test-shards ARGS="--record"      refresh scripts/test-timings/server.tsv
test-shards:
	@bash $(SCRIPTS)/test-shards.sh $(ARGS)

# Proves the shard runner cannot lose a test or swallow a failure (~5 s).
test-shards-selftest:
	@bash $(SCRIPTS)/test-shards-selftest.sh

# The rolling-upgrade leg's acceptance test: three local runs of scripts/ringroll/roll.sh side by side (v1.3.0 built from its
# tag here, rolled to this tree and finalized), the store anchors, the tamper cases and the
# mutation table. ~25 to 35 minutes; no VM.
ringroll-selftest:
	@bash $(SCRIPTS)/ringroll-selftest.sh

# The fast check: what the change since
# the base can have broken, in a minute or two. NOT a push gate; scripts/ci.sh is.
#   make check                     base = merge-base with upstream / the work branch
#   make check ARGS="--base REF"   or ARGS="--list" to print the plan only
# make reports any failure as exit 2; run scripts/check.sh directly for the exact code.
check:
	@bash $(SCRIPTS)/check.sh $(ARGS)

check-selftest:
	@bash $(SCRIPTS)/check-selftest.sh

# The org-repo export tool (scripts/export-repo.sh) on a throwaway fixture repository:
# local only, no network, a fake noreply identity.
export-tool-selftest:
	@bash $(SCRIPTS)/export-repo-selftest.sh

# The doc index is generated from each document's **Status:** line, so it cannot
# drift.
# docs/user/ai/protocol.json and errors.json are generated from transport/opcodes.go and
# cluster/code.go (cmd/gen-aitables). The driver vectors stay the wire authority.
ai-tables:
	go run ./cmd/gen-aitables

ai-tables-check:
	go test -count=1 -run 'TestCommittedTablesMatchTheGoTables' ./cmd/gen-aitables

docs-check:
	@bash $(SCRIPTS)/docs-status.sh --check

# Every user-visible change adds one fragment under docs/changelog.d/; this check
# refuses an empty or unfinished fragment. It never edits or compares CHANGELOG.md,
# so a branch adding only a fragment passes. At release time run
# scripts/changelog-assemble.sh --write.
changelog-check:
	@bash $(SCRIPTS)/changelog-assemble.sh --check

changelog-selftest:
	@bash $(SCRIPTS)/changelog-assemble-selftest.sh

docs-sync:
	@bash $(SCRIPTS)/docs-status.sh --sync

# Proves the archive sweep cannot touch anything outside docs/. Mutates
# the tree, then restores it.
docs-selftest:
	@bash $(SCRIPTS)/docs-status-selftest.sh

# docs/user/ must not reference internals/, specs/ or bugs/.
docs-audience:
	@bash $(SCRIPTS)/docs-audience-check.sh

# A documented config default must match hoardDB/config/config.go.
docs-defaults:
	@bash $(SCRIPTS)/docs-defaults-check.sh

# The defaults gate fails when the metrics listen default and its docs differ.
docs-defaults-selftest:
	@bash $(SCRIPTS)/docs-defaults-check-selftest.sh

# Every metric, HOARDDB_ variable and db.<bucket>.<verb>() a user page names
# must exist in the code. Hard; about 4 s; the same check the site runs, alone.
docs-names:
	@bash ../website/scripts/claims-check.sh --stage docs

# A live document must spell an environment variable the way the code reads it
# (BUG-0265).
docs-env:
	@bash $(SCRIPTS)/docs-env-check.sh

# Every hoarddb_ metric name in docs/user/ must have a Go descriptor under
# hoardDB/.
docs-metric-names:
	@bash $(SCRIPTS)/docs-metric-names-check.sh

# The metric-name gate fails on a dead name in docs/user/ and names the file.
docs-metric-names-selftest:
	@bash $(SCRIPTS)/docs-metric-names-check-selftest.sh

# A user page must not describe the retired per-bucket layout (BUG-0281). A
# warning, not a gate: three words, quiet since the rewrite.
docs-store-layout:
	@bash $(SCRIPTS)/docs-store-layout-check.sh || echo "docs-store-layout: WARNING (not blocking): see the lines above"

# The CLI is hoarddb and the server hoarddb-server, in every build and every
# live document (BUG-0271). The selftest proves the check fails on each old name.
binary-names:
	@bash $(SCRIPTS)/binary-name-check.sh
	@bash $(SCRIPTS)/binary-name-check-selftest.sh

# read_back retries instead of reading once (BUG-0185); needs no Docker. The second line is the
# first-five-minutes gate's selftest (no Docker): its case 9 also checks that the real quickstart
# and installation pages still carry valid markers, so a page that no longer matches the gate
# fails here, not in the release run.
docker-smoke-selftest:
	@bash $(SCRIPTS)/docker-smoke-selftest.sh
	@bash $(SCRIPTS)/first-five-gate-selftest.sh

# The install path is `git clone` + `make build` + a Docker image the user
# builds: no served install script and no registry image.
# Milliseconds, and it lives in hygiene for the same reason the
# leak lint does — a leftover is caught in the author's worktree.
install-path:
	@bash $(SCRIPTS)/install-path-check-selftest.sh
	@bash $(SCRIPTS)/install-path-check.sh

# ci's gate 7 runs these two too; running them here catches a fixed address or a
# stale citation in the author's own worktree, in seconds, instead of stopping a
# full ci run. Absent from the published tree, so skipped there.
# HOARDDB_HYGIENE_DONE=1 is set by scripts/ci.sh's preflight, which runs these
# four steps (as part of gate 7's list) immediately before docs-all on the same tree.
hygiene:
ifeq ($(HOARDDB_HYGIENE_DONE),1)
	@echo "hygiene: skipped (scripts/ci.sh ran these steps on this tree just before)"
else
	@if [ -f $(SCRIPTS)/private-ref-check.sh ]; then bash $(SCRIPTS)/private-ref-check.sh; fi
	@if [ -f $(SCRIPTS)/citation-check.sh ]; then bash $(SCRIPTS)/citation-check.sh; fi
	@if [ -f $(SCRIPTS)/bench/bench-scripts-selftest.sh ]; then out=$$(bash $(SCRIPTS)/bench/bench-scripts-selftest.sh 2>&1) || { printf '%s\n' "$$out" | grep -E '^(FAIL|bench-scripts-selftest)' >&2; exit 1; }; fi
	@if [ -f $(SCRIPTS)/cluster-sleep-lint.sh ]; then $(MAKE) --no-print-directory cluster-sleep-lint; fi
	@if [ -f $(SCRIPTS)/perf-gate-selftest.sh ]; then bash $(SCRIPTS)/perf-gate-selftest.sh >/dev/null || { bash $(SCRIPTS)/perf-gate-selftest.sh | grep -v '^PASS'; exit 1; }; fi
	@if [ -f $(SCRIPTS)/public-leak-lint.sh ]; then $(MAKE) --no-print-directory leak-lint; fi
	@if [ -f $(SCRIPTS)/install-path-check.sh ]; then $(MAKE) --no-print-directory install-path; fi
endif

# Internal words and private places in a file the export ships (scripts/public-leak-lint.sh):
# the export's own leak guard plus the labels a pre-publication read found in comments, on
# exported files only; fails on a finding not in scripts/public-leak-lint-baseline.tsv. The
# per-change form for a builder is the range of the branch:
#   make leak-lint ARGS="--range next..HEAD"     (seconds); no ARGS lints every exported file (~25 s)
leak-lint:
	@bash $(SCRIPTS)/public-leak-lint-selftest.sh >/dev/null || { bash $(SCRIPTS)/public-leak-lint-selftest.sh | grep -v '^PASS'; exit 1; }
	@bash $(SCRIPTS)/public-leak-lint.sh $(ARGS)
	@bash $(SCRIPTS)/core-comments-lint-selftest.sh

# No NEW bare time.Sleep in hoardDB/cluster/harness (scripts/cluster-sleep-lint.sh;
# the baseline is scripts/cluster-sleep-baseline.tsv). Seconds; also part of hygiene.
cluster-sleep-lint:
	@bash $(SCRIPTS)/cluster-sleep-lint-selftest.sh >/dev/null || { bash $(SCRIPTS)/cluster-sleep-lint-selftest.sh | grep -v '^PASS'; exit 1; }
	@bash $(SCRIPTS)/cluster-sleep-lint.sh

# The cluster fault matrix and the seeded random schedule with the acknowledged-write audit
# (scripts/cluster-fault-seeds.sh; they skip unless HOARDDB_HARNESS_FAULT is set). The per-merge
# form is 3 seeds and the matrix rows (about 3.5 minutes measured, longer on a loaded host);
# the nightly form is 20 or more seeds and is the entry point for a cron or VM job:
#   make cluster-fault-seeds ARGS="--seeds 5 --seeds-only"
#   make cluster-fault-nightly                       (HOARDDB_FAULT_NIGHTLY_SEEDS=40 for more)
cluster-fault-seeds:
	@bash $(SCRIPTS)/cluster-fault-seeds.sh $(ARGS)

cluster-fault-nightly:
	@bash $(SCRIPTS)/cluster-fault-seeds.sh --nightly $(ARGS)

cluster-fault-seeds-selftest:
	@bash $(SCRIPTS)/cluster-fault-seeds-selftest.sh

# Does this branch touch cluster code, and so owe the fault gate (scripts/touches-cluster.sh)?
# Exits 0 and prints the paths when it does:
#   make touches-cluster ARGS=next
touches-cluster:
	@bash $(SCRIPTS)/touches-cluster.sh $(ARGS)

touches-cluster-selftest:
	@bash $(SCRIPTS)/touches-cluster-selftest.sh

# The performance gate (ci.sh gate 16): one loopback node on a real disk, a seed
# and a 20 s leg, several minutes. Not part of docs-all or lint.
perf-gate:
	@bash $(SCRIPTS)/perf-gate.sh

# The closing rule as a check: a bug cannot read as closed without its evidence:
# an S1/S2 at fixed with no verification, a fix part with no bug of its own, a
# t.Skip whose bug is not open. Warn mode: the script prints findings and exits 0, so the target
# never fails (see --strict below).
bug-close-check:
	@bash $(SCRIPTS)/bug-close-check.sh

# Proves the check reports each class and only those, on fixture trees; this one
# does gate, because a broken selftest means the findings above mean nothing.
bug-close-check-selftest:
	@bash $(SCRIPTS)/bug-close-check-selftest.sh

# A document that says a file does not exist while it does (BUG-1257).
spec-absent-claim-check:
	@bash $(SCRIPTS)/spec-absent-claim-check.sh

spec-absent-claim-check-selftest:
	@bash $(SCRIPTS)/spec-absent-claim-check-selftest.sh

# The per-change docs gate: the four fast checks, about 22 s. docs-all is docs-fast plus hygiene (125 s) and the slower checks, 3m01s in
# total, and stays the pre-push and CI gate. docs-fast is a prerequisite so that a check
# added to it cannot be missing from docs-all, which the merge gate runs in its place.
# bug-close-check is warn only (its findings print, a build never fails on them);
# its selftest gates; the pair costs about 3 s here (check 2.8 s, selftest 0.5 s).
docs-fast: docs-check docs-links docs-audience docs-selftest docs-defaults-selftest docs-metric-names-selftest changelog-selftest changelog-check bug-close-check-selftest bug-close-check spec-absent-claim-check-selftest spec-absent-claim-check

docs-all: docs-fast ai-tables-check docs-defaults docs-env docs-metric-names docs-names docs-store-layout binary-names docker-smoke-selftest hygiene

# Assemble the public tree and prove it builds, lints and tests on its own
# Publishes nothing.
publish-tree-check:
	@bash $(SCRIPTS)/publish-tree-check.sh

# Proves the checks of the ring encryption acceptance run can fail: a marker
# planted in a ring store, a ring log or the rest of a data directory is found
# (seconds; no server is started).
ring-encryption-acceptance-selftest:
	@bash $(SCRIPTS)/ring-encryption-acceptance-selftest.sh

# The durability drill: kill -9 a node in the middle
# of a write load, restart it on the same data directory, and count every
# acknowledged write back. It starts real servers and takes minutes, so it is
# run by hand, not by ci.sh.
durability-drill:
	@bash $(SCRIPTS)/durability-drill.sh

# Proves the drill can fail: a store that lost one acknowledged document, a
# duplicate, a document never sent, and a data directory on tmpfs (seconds; no
# server is started). Gate 7 of ci.sh runs it.
durability-drill-selftest:
	@bash $(SCRIPTS)/durability-drill-selftest.sh

# Proves the power-cut drill's argument checks, local-host refusal, exact
# client commands and verdict counts with a stub ssh (seconds; no VM).
# Gate 7 of ci.sh runs it.
durability-powercut-drill-selftest:
	@bash $(SCRIPTS)/durability-powercut-drill-selftest.sh
else
# The published tree has no gate list; "ci" is the public subset: format,
# vet, tests and the pinned linter (lint runs all four), then the doc links.
ci: lint docs-links
endif

# --- End-to-end runs ---
# The default ports are one pair per host (:7433 driver, :4434 internode), so a
# second run - or a server left behind by an earlier one - collides, and the
# symptom is a fresh binary dying on "address already in use" while the CLI
# talks to the OLD process. These refuse that instead of binding under it:
#
#   make e2e-preflight                      is the default pair free?
#   make e2e-preflight ARGS="--name alice --base 17433"    this run's own triple
#   make e2e-stop ARGS="--name alice"       stop this run's server
e2e-preflight:
	@bash $(SCRIPTS)/e2e-preflight.sh $(ARGS)

e2e-stop:
	@bash $(SCRIPTS)/e2e-preflight.sh $(ARGS) --stop

# Ring encryption at rest acceptance: a sealed
# single node with its refusals and mode switch, a plaintext control, the escrow
# rehearsal (a sealed node recovered from its exported node master), and three
# sealed nodes in a cluster, written through the CLI and grepped raw. About a
# minute; it builds its own binaries into its own scratch directory and never
# touches ./data.
#
#   make ring-encryption-acceptance                        every leg, free ports chosen
#   make ring-encryption-acceptance ARGS="--leg escrow"    one leg (single, escrow or cluster)
#   make ring-encryption-acceptance ARGS="--base 27400"    ports 27400 to 27449
ring-encryption-acceptance:
	@bash $(SCRIPTS)/ring-encryption-acceptance.sh $(ARGS)
