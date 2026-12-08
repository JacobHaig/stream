.PHONY: all fmt fmt-check vet test cover check

GO ?= go

all: check

# Format all Go files in place.
fmt:
	gofmt -w .

# Fail if any Go file is not gofmt-formatted.
fmt-check:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed on:"; echo "$$out"; exit 1; fi

vet:
	$(GO) vet ./...

# Every test runs with the race detector.
test:
	$(GO) test -race ./...

# Tests with a coverage profile in coverage.out, then the total.
cover:
	$(GO) test -race -covermode=atomic -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -n 1

check: fmt-check vet test
