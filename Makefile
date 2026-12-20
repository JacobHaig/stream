# Run 'make help' for the list of targets.
#
# Variables you can set on the command line:
#   DIR=path        project folder for validate, run, serve and show (default: the demo)
#   ADDR=host:port  address for serve (default 127.0.0.1:8081; never 8080)
#   TABLE=name      table for show
#   SIZE=small|full benchmark size (default full)
#   RUNS=n          benchmark repetitions (default 5)
#   LABEL=word      name added to a saved benchmark record
#   FUZZTIME=30s    time per fuzz target
#
# On Windows, install GNU make (scoop install make) and Git for Windows. make
# then works from cmd, PowerShell and Git Bash.

# The recipes need sh, awk, rm and other Unix tools. Git for Windows ships them
# in usr/bin, which cmd and PowerShell do not have on PATH, so add it here.
ifeq ($(OS),Windows_NT)
GIT_ROOT := $(firstword $(subst /mingw64/, ,$(subst $() ,?,$(shell git --exec-path))))
export PATH := $(subst /,\,$(subst ?, ,$(GIT_ROOT)))\usr\bin;$(PATH)
SHELL := sh.exe
endif

GO       ?= go
EXE      := $(shell $(GO) env GOEXE)
BIN      := bin/stream$(EXE)
DEMO     := _scratch/shop
DIR      ?= $(DEMO)
ADDR     ?= 127.0.0.1:8081
SIZE     ?= full
RUNS     ?= 5
LABEL    ?=
FUZZTIME ?= 30s

# Release builds: one binary per system, with no C code so it runs anywhere.
PLATFORMS := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64

.DEFAULT_GOAL := help
.PHONY: help all project check hooks fmt fmt-check vet names names-check names-baseline test test-fast e2e cover cover-html fuzz \
	build install release clean \
	demo demo-data validate run run-continuous serve show \
	examples example-medallion example-medallion-sql example-local example-typed \
	bench bench-small bench-save bench-compare bench-history 	replay replay-medium replay-large replay-memory shapes 	spine-test spine-bench spine-bench-full spine-bench-state-over-memory

help: ## Show this list
	@awk 'BEGIN {FS = ":.*## "} /^## / {printf "\n%s\n", substr($$0, 4)} /^[a-z0-9-]+:.*## / {printf "  %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@echo

## Develop

all: check

check: ## Every check a change must pass before a push (scripts/check.sh): format, vet, names, contrast, no-C build, approved modules, race tests
	bash scripts/check.sh

hooks: ## Turn on the repository's git hooks, including the pre-push check
	git config core.hooksPath .githooks

fmt: ## Format every Go file in place
	gofmt -w .

fmt-check: ## Fail if a Go file is not formatted
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed on:"; echo "$$out"; exit 1; fi

vet: ## Run go vet
	$(GO) vet ./...

names: ## List every one- or two-character name the code declares
	$(GO) run ./internal/tools/shortnames ./...

names-check: ## Fail if a package declares more short names than the baseline allows
	$(GO) run ./internal/tools/shortnames -gate ./...

names-baseline: ## Rewrite the short-name baseline; a count may only go down
	$(GO) run ./internal/tools/shortnames -write-baseline ./...

test: ## Run every test with the race detector (needs a C compiler)
	$(GO) test -race ./...

test-fast: ## Run every test without the race detector
	$(GO) test ./...

e2e: ## Run the end-to-end tests: whole pipelines on a folder and on fake S3, and the server
	$(GO) test -race -count=1 ./e2e/...

cover: ## Run the tests with coverage; print the total
	$(GO) test -race -covermode=atomic -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -n 1

cover-html: cover ## Open the coverage report in a browser
	$(GO) tool cover -html=coverage.out

fuzz: ## Fuzz each parser and decoder for FUZZTIME
	$(GO) test -run '^$$' -fuzz '^FuzzParse$$' -fuzztime $(FUZZTIME) ./internal/sql/parser
	$(GO) test -run '^$$' -fuzz '^FuzzParseYAML$$' -fuzztime $(FUZZTIME) ./config
	$(GO) test -run '^$$' -fuzz '^FuzzCSVDecode$$' -fuzztime $(FUZZTIME) ./format
	$(GO) test -run '^$$' -fuzz '^FuzzJSONLinesDecode$$' -fuzztime $(FUZZTIME) ./format
	$(GO) test -run '^$$' -fuzz '^FuzzJSONRows$$' -fuzztime $(FUZZTIME) ./format
	$(GO) test -run '^$$' -fuzz '^FuzzFromEncoding$$' -fuzztime $(FUZZTIME) ./row
	$(GO) test -run '^$$' -fuzz '^FuzzChunkedReadIsAtomic$$' -fuzztime $(FUZZTIME) ./source/files

## Build and ship

build: ## Build the stream command into bin/
	$(GO) build -trimpath -o $(BIN) ./cmd/stream
	@echo "built $(BIN)"

install: ## Install the stream command into your Go bin folder
	$(GO) install -trimpath ./cmd/stream

release: ## Build stream for every platform into dist/
	@rm -rf dist && mkdir -p dist
	@for p in $(PLATFORMS); do \
		os=$${p%/*}; arch=$${p#*/}; ext=; [ $$os = windows ] && ext=.exe; \
		out=dist/stream-$$os-$$arch$$ext; \
		echo "building $$out"; \
		CGO_ENABLED=0 GOOS=$$os GOARCH=$$arch $(GO) build -trimpath -o $$out ./cmd/stream || exit 1; \
	done

clean: ## Remove built binaries, coverage output and the demo
	rm -rf bin dist coverage.out $(DEMO)

## Run the engine

# project creates the demo the first time a target needs it, when DIR is the
# default. It uses make's own functions, not shell syntax, so it works the
# same whether make runs its recipes in sh or in cmd.exe.
project:
ifeq ($(DIR),$(DEMO))
	$(if $(wildcard $(DEMO)),,$(GO) run ./examples/sql-medallion -dir $(DEMO))
endif

demo: demo-data ## Build the demo project, then serve it with the dashboard at ADDR
	$(MAKE) serve DIR=$(DEMO)

demo-data: ## Create the demo project (the sql-medallion example, pipeline "shop") in _scratch/shop
	$(GO) run ./examples/sql-medallion -dir $(DEMO) -fresh
	@echo "demo project ready in $(DEMO)"

validate: build project ## Parse and check the SQL in DIR; print each table's schema and plan
	$(BIN) validate $(DIR)

run: build project ## Run the pipelines in DIR once
	$(BIN) run $(DIR) --once

run-continuous: build project ## Run the pipelines in DIR until Ctrl-C, checking for new files every 10s
	$(BIN) run $(DIR) --continuous

serve: build project ## Serve DIR: dashboard at http://ADDR/, API at /api/, metrics at /metrics
	@echo "dashboard: http://$(ADDR)/  (Ctrl-C to stop)"
	$(BIN) serve $(DIR) --addr $(ADDR)

show: build project ## Print the rows of TABLE in DIR
	@if [ -z "$(TABLE)" ]; then echo "usage: make show TABLE=name [DIR=path]"; exit 2; fi
	$(BIN) show $(TABLE) --dir $(DIR)

## Examples

examples: ## Run every example but storage-s3 (go run ./examples/NAME runs one; examples/README.md lists them)
	@for d in examples/*/; do 		n=$$(basename $$d); [ $$n = storage-s3 ] && continue; 		args=; [ $$n = run-serve ] && args="-addr 127.0.0.1:0"; 		echo "=== $$n"; $(GO) run ./$$d $$args || exit 1; 	done

## Benchmarks

bench: ## Run the benchmark suite once and print the report
	$(GO) run ./bench/cmd/report -size $(SIZE)

bench-small: ## A quick benchmark run on the small data set
	$(GO) run ./bench/cmd/report -size small

bench-save: ## Run the suite RUNS times and save a record in bench/results
	$(GO) run ./bench/cmd/report -size $(SIZE) -repeat $(RUNS) -save bench/results $(if $(LABEL),-label $(LABEL))

bench-compare: ## Compare the two newest saved records
	@set -- $$(ls bench/results/*.json | tail -n 2); \
	if [ $$# -lt 2 ]; then echo "need two records in bench/results; run make bench-save"; exit 2; fi; \
	$(GO) run ./bench/cmd/compare "$$1" "$$2"

bench-history: ## Show the medians of every saved record
	$(GO) run ./bench/cmd/compare bench/results

replay: ## Replay late, swapped and repeated batches through the engine and check every update (small, seconds)
	$(GO) run ./bench/cmd/replay -size small

replay-medium: ## The replay suite at medium size (about 60 MiB of input)
	$(GO) run ./bench/cmd/replay -size medium

replay-large: ## The replay suite with about 1 GiB of input (needs 5 GB free disk)
	$(GO) run ./bench/cmd/replay -size 1g

replay-memory: ## What a 1 GiB run allocates, by step and by layer (needs 5 GB free disk)
	$(GO) run ./bench/cmd/replay -size 1g -measure

shapes: ## Ingest the same rows as 1 file, 100 files, 100k files and 1 row an epoch, and say what each costs (nothing on disk)
	$(GO) run ./bench/cmd/shapes

## Spine prototype (phase 0 of the distributed compute plan)

spine-test: ## Run the spine prototype's tests, including the twenty-kill crash test
	$(GO) test -race -count=1 ./internal/spine/...

spine-bench: ## A small spine measurement, seconds (correctness, throughput, lookups, GC)
	$(GO) run ./internal/spine/cmd/spinebench -changes 2000000 -keys 200000 -rows 4 		-mem 32MiB -cache 16MiB -epoch 250000 -lookups 20000 -label "small"

spine-bench-full: ## P1's correctness and throughput run: 50M changes against the oracle (minutes, ~5 GB of disk)
	$(GO) run ./internal/spine/cmd/spinebench -changes 50000000 -keys 5000000 -rows 4 		-mem 200MiB -cache 64MiB -epoch 1000000 -lookups 100000 		-json spine-p1-correctness.json -label "P1 correctness and throughput"

# What P1's memory, latency and GC checks are about is state larger than the
# memory the process may use, not a larger absolute size. This target shrinks
# the budget instead of growing the data: 2.04 GiB of state behind a 64 MiB
# write buffer, 32x, with GOMEMLIMIT derived from that budget as a worker
# would derive it (-gomemlimit auto, spine.Options.Footprint). The
# target it replaced asked for a 20 GiB spine and about 50 GB of free disk,
# which bought a larger number and the same ratio.
#
# The arithmetic: one entry costs keysize + rowsize + 5 bytes on disk, so
# 16 + 200 + 5 = 221 (222.1 measured, with the block index). 3.2M keys x 4
# rows is 12.8M cells, and 32M changes over them leave 77% of the cells with
# a weight that is not zero, so the spine holds about 9.87M entries, or
# 2.04 GiB. 2.04 GiB / 64 MiB = 32.7.
#
# The disk it needs is not the state: writing it costs 3.10x in write
# amplification, and a compaction holds the old runs and the merged run at
# once, so the measured peak is 20.87 GiB and 5.70 GiB is left at the end.
# All of it is removed when the run ends.
spine-bench-state-over-memory: ## P1's memory, latency and GC run: 2 GiB of state behind a 64 MiB write buffer, 32x, no oracle (3 min, 21 GB of disk at its peak, removed at the end)
	$(GO) run ./internal/spine/cmd/spinebench -changes 32000000 -keys 3200000 -rows 4 		-keysize 16 -rowsize 200 -mem 64MiB -cache 32MiB -gomemlimit auto 		-epoch 2000000 -lookups 100000 -verify=false 		-json spine-p1-state-over-memory.json -label "P1 state 32x the write-buffer budget"
