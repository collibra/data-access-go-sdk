# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
make build          # go build ./...
make test           # run tests with gotestsum
make test-coverage  # run tests with coverage (output in .tests/)
make lint           # run golangci-lint, then go fmt (rewrites unformatted files)
make fix-lint       # auto-fix lint issues
make gql            # regenerate GraphQL code (genqlient + alias tool + doctags tool)
make fetch-schema   # fetch GraphQL schema from Collibra server (needs COLLIBRA_URL, COLLIBRA_USERNAME, COLLIBRA_PASSWORD)
```

To run a single test:
```bash
go test ./services/ -run 'TestDataSourceServiceTestSuite/TestDataSources$'
```

The `*TestSuite` tests in `services/` are end-to-end: they need `COLLIBRA_URL`, `COLLIBRA_USER` (not `COLLIBRA_USERNAME`) and `COLLIBRA_PASSWORD`, and can create and delete data on that server. `make test` runs them too.

## Architecture

This is a Go SDK (package `sdk`) for the Collibra Data Access GraphQL API. The module is `github.com/collibra/data-access-go-sdk`.

### Layers

**`client.go` (root)** — Public entry point. `NewClient(url, ...opts)` returns `(*CollibraClient, error)`. Service clients are accessed through methods like `.AccessControl()`, `.DataSource()`, etc.

**`services/`** — One file per domain (access_control, access_request, data_source, data_object, importer, exporter, job, user, roles, grant_category, site). Tests use `testify/suite`.

**`types/`** — Exported types re-aliased from `internal/schema/generated.go` via the `cmd/alias` code generator. `errors.go` defines sentinel errors and error types.

### Key patterns

- **Functional options**: `WithUsername`, `WithPassword`, `WithLogger`, `WithRetryMax`, etc. on `NewClient`.
- **Pagination**: Every list operation `ListX` except `ListGrantCategories` (returns a slice) has a page function `ListXPage(ctx, …, types.PageRequest, ops...)` that returns a `types.Page[T]` via `internal.FetchPage`. `ListX` is a thin wrapper: `internal.Iterate` over `ListXPage`. The cursor and limit contract is documented on `types.PageRequest` and `types.Page`.
- **Error wrapping**: GraphQL client errors are wrapped in `ErrClient`. Match error types such as `*types.ErrNotFound` with `errors.As`, and sentinel values such as `types.ErrMissingPageCursor` with `errors.Is`.
- **Adding a new operation**: write `.graphql` file in `internal/schema/queries/`, run `make gql` (needs the gitignored `internal/schema/schema.graphql`; get it with `make fetch-schema`), add method to the relevant service in `services/`.
