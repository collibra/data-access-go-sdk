.PHONY: gql fetch-schema fetch-local-schema fix-lint lint build test test-changed test-coverage install-tools betty-build

ifeq ($(GITHUB_ACTIONS),true)
gotestsum := go run gotest.tools/gotestsum@latest --format github-actions --format-hide-empty-pkg --debug
else
gotestsum := go run gotest.tools/gotestsum@latest --format testname --debug
endif

gql:
	go run github.com/Khan/genqlient internal/schema/genqlient.yaml
	go run github.com/collibra/data-access-go-sdk/cmd/alias --input internal/schema/generated.go --output types/generated.go
	go run github.com/collibra/data-access-go-sdk/cmd/doctags --schema internal/schema/schema.graphql --generated internal/schema/generated.go --output internal/schema/generated.go

fetch-schema:
	@ .script/fetch-schema.sh --output internal/schema/schema.graphql --login ${COLLIBRA_USERNAME} --password ${COLLIBRA_PASSWORD} --url ${COLLIBRA_URL}

fetch-local-schema:
	npx --yes @apollo/rover graph introspect http://localhost:8080/query --output internal/schema/schema.graphql

fix-lint:
	go fmt ./...
	golangci-lint run --fix ./...

lint:
	golangci-lint run ./...
	go fmt ./...

build:
	go build ./...

test:
	$(gotestsum) -- -race ./...

test-coverage:
	$(gotestsum) --junitfile .tests/test-results.xml --jsonfile .tests/test-results.json -- -coverpkg=./... -covermode=atomic -coverprofile=.tests/coverage.out -race -mod=readonly ./...

# Runs only the tests a change can affect (see .script/changed-tests.sh).
# One `go test` call per line the script prints: <-run regex, or - for none><TAB><packages>.
TEST_BASE ?= origin/main
RACE ?= -race
test-changed:
	@plan="$$(BASE=$(TEST_BASE) .script/changed-tests.sh)" || exit 1; \
	if [ -z "$$plan" ]; then echo "test-changed: no test is affected by this change"; exit 0; fi; \
	printf '%s\n' "$$plan" | while IFS="$$(printf '\t')" read -r run pkgs; do \
		if [ "$$run" != "-" ]; then $(gotestsum) -- $(RACE) -mod=readonly -run "$$run" $$pkgs || exit 1; \
		else $(gotestsum) -- $(RACE) -mod=readonly $$pkgs || exit 1; fi; \
	done

GOLANGCI_LINT_VERSION ?= v2.15.0
TOOLS_BIN ?= $(or $(shell go env GOBIN),$(shell go env GOPATH)/bin)

# Installs the pinned golangci-lint.
install-tools:
	GOBIN="$(TOOLS_BIN)" GOTOOLCHAIN="go$$(sed -n 's/^go //p' go.mod)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

# The gate Betty runs: build, lint and test.
BETTY_TOOLS_BIN ?= $(or $(TMPDIR),/tmp)/golangci-lint-bin

betty-build: TOOLS_BIN = $(BETTY_TOOLS_BIN)
betty-build: export PATH := $(BETTY_TOOLS_BIN):$(PATH)
betty-build: install-tools
	"$(BETTY_TOOLS_BIN)/golangci-lint" version
	$(MAKE) build
	$(MAKE) lint
	@race=-race; \
	if [ "$$(go env CGO_ENABLED)" != "1" ]; then race=; echo "betty-build: cgo is off (no C compiler?), so the tests run without -race; CI runs them with it"; fi; \
	$(MAKE) test-changed RACE="$$race"
