# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
make build          # go build ./...
make test           # run tests with gotestsum
make test-coverage  # run tests with coverage (output in .tests/)
make lint           # run golangci-lint + go fmt check
make fix-lint       # auto-fix lint issues
make install-tools  # install the pinned golangci-lint (built with go.mod's Go version) into your GOBIN
make gql            # regenerate GraphQL code (genqlient + alias tool + doctags tool)
make fetch-schema   # fetch GraphQL schema from Collibra server (needs COLLIBRA_USERNAME, COLLIBRA_PASSWORD)
```

To run a single test:
```bash
go test ./services/... -run TestDataSourceClientTestSuite/TestCreateDataSource
```

## Architecture

This is a Go SDK (package `sdk`) for the Collibra Data Access GraphQL API. The module is `github.com/collibra/data-access-go-sdk`.

### Layers

**`client.go` (root)** — Public entry point. `NewClient(url, ...opts)` returns `*CollibraClient`. Service clients are accessed through methods like `.AccessControl()`, `.DataSource()`, etc.

**`services/`** — One file per domain (access_control, data_source, data_object, importer, exporter, job, user, roles, grant_category, site). Tests use `testify/suite`.

**`types/`** — Exported types re-aliased from `internal/schema/generated.go` via the `agen` code generator. `errors.go` defines sentinel errors.

### Key patterns

- **Functional options**: `WithUsername`, `WithPassword`, `WithLogger`, `WithMaxRetries`, etc. on `NewClient`.
- **Pagination**: Every list operation `ListX` has a page function `ListXPage(ctx, …, types.PageRequest, ops...)` that returns a `types.Page[T]` via `internal.FetchPage`. `ListX` is a thin wrapper: `internal.Iterate` over `ListXPage`. The cursor and limit contract is documented on `types.PageRequest` and `types.Page`.
- **Error wrapping**: GraphQL client errors are wrapped in `ErrClient`. Check domain errors with `errors.Is`.
- **Adding a new operation**: write `.graphql` file in `internal/schema/queries/`, run `make gql`, add method to the relevant service in `services/`.

## Working with Betty (PESTO)

Betty runs this repository through the shared pack `data-access/data-access-go-service`, which lives in `collibra/data-access-utils` (`.pesto/packs/data-access/data-access-go-service.pack.yaml`). Its gate is `make betty-build`, which the pack always runs and which must exist in the Makefile: it installs the pinned golangci-lint, then runs `make build`, `make lint` and `make test-changed` (only the tests the change can affect, selected by `.script/changed-tests.sh`; it runs everything when it cannot tell). A change that does not pass it is not pushed. The overrides a run needs are in `.pesto/submit-overrides.json`.

- **This is a public SDK.** Exported names, signatures, types and behaviour are a contract for every consumer, `data-access-backend` above all. Keep a change scoped to its story and do not rename, remove or reshape anything exported unless the story says so.
- **Never hand-edit `internal/schema/generated.go` or `types/generated.go`.** Change the `.graphql` file and run `make gql`. A `.graphql` change without its regenerated output is wrong.
- **Pagination.** Every `ListX` has a `ListXPage`, and `ListX` stays a thin `internal.Iterate` over it.
- **Tests.** `make test-coverage` runs the offline unit tests in `internal/` and the end-to-end suites in `services/`. The service suites need `COLLIBRA_URL`, `COLLIBRA_USER` and `COLLIBRA_PASSWORD`, which Betty gets from its test-instance secret. They create and change data on a shared instance, so give every entity a test creates a unique name and clean up what it creates. Add or extend the service test each acceptance criterion needs.
- **Commits.** Subjects end with the Jira key, for example `feat: return data source capabilities (DEV-237858)`.
- **Schema refresh.** `make fetch-schema` and `make fetch-local-schema` need a live server and are not part of the gate. A story that needs a newer GraphQL schema needs `internal/schema/schema.graphql` refreshed by an engineer first (the `update-gql-schema` workflow does it on a schedule).
- **CI.** CI runs `go mod tidy`, build, golangci-lint, `make test-coverage` against a live Collibra server, SonarQube and FOSSA. Only CI runs the SonarQube and FOSSA scans.
