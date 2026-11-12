GO ?= go
STATICCHECK ?= $(shell command -v staticcheck 2>/dev/null || echo "$$($(GO) env GOPATH)/bin/staticcheck")
BINS := zkserver zkcli

.PHONY: build fmt lint test stress e2e lin check

# Builds every binary whose cmd/<name> directory exists (they arrive in Task 15).
build:
	@mkdir -p bin
	@for b in $(BINS); do \
		if [ -d cmd/$$b ]; then $(GO) build -o bin/$$b ./cmd/$$b || exit 1; fi; \
	done

fmt:
	gofmt -w .

lint:
	@out="$$(gofmt -l .)"; if [ -n "$$out" ]; then echo "gofmt needed on:"; echo "$$out"; exit 1; fi
	$(GO) vet ./...
	@test -x "$(STATICCHECK)" || { echo "staticcheck missing: go install honnef.co/go/tools/cmd/staticcheck@latest"; exit 1; }
	"$(STATICCHECK)" ./...

test:
	$(GO) test -race ./...

stress:
	$(GO) test -race -count=50 -timeout 30m -run 'Figure8|Churn' ./internal/raft/...

e2e: build
	$(GO) test -tags e2e ./tests/...

lin:
	$(GO) test -tags linearizability ./tests/...

# Lint first, then tests, so we never test unformatted code and the output doesn't get mixed up.
check:
	@$(MAKE) --no-print-directory lint
	@$(MAKE) --no-print-directory test
