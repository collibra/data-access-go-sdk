# Review instructions

Review against `CLAUDE.md` and this file.

## What Important means here

Reserve Important for findings that break consumers or would hurt in production: a changed or removed exported name, signature, type or behaviour; a broken pagination contract; incorrect logic; a test that would still pass with the behaviour it names removed.

## Evidence

- Cite `file:line` for every finding. A behaviour claim needs the code that shows it, not an inference from a name.
- A duplication finding names the existing implementation that should be reused.

## Do not report

- Anything CI already fails on: golangci-lint, formatting, `go mod tidy` drift.
- Generated code: `internal/schema/generated.go` and `types/generated.go`. A hand edit to either is a finding; their regenerated content is not.

## Always check

This is a public SDK, so a diff-reader misses these most often:

- An exported name, signature, field or behaviour changed or removed, which breaks every consumer.
- A `ListX` without its `ListXPage`, or a page function that breaks the cursor and limit contract documented on `types.PageRequest` and `types.Page`.
- An error returned without `ErrClient` wrapping, or a domain error that `errors.Is` cannot match.
- A nil pointer, empty slice or zero value that the GraphQL schema distinguishes (leave unchanged versus clear) sent the wrong way.
- A `.graphql` change whose generated output was not regenerated.
- A new fragment whose fields an existing fragment on the same type already covers (name the one to reuse), or a new exception in `allowedOverlaps` without a good reason.
- A service test that would still pass if the behaviour it names were removed, or that creates data on the shared test instance without a unique name or without cleaning up.
