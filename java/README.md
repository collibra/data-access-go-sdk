# Collibra Data Access SDK for Java

Java 21 client for the Collibra Data Access GraphQL API. It is the counterpart of the Go SDK in the repository root and talks to the same API with the same GraphQL operations.

```java
try (CollibraClient client =
    CollibraClient.builder("https://data-access.example.com")
        .username("user")
        .password("secret")
        .build()) {
  var me = client.user().getCurrentUser();
}
```

## Layout

| Path | What |
| --- | --- |
| `sdk/` | The library (`com.collibra.dataaccess:data-access-sdk`). |
| `sdk/src/main/java/.../CollibraClient.java` | Entry point; `builder(url)` and one accessor per service. |
| `sdk/src/main/java/.../services/` | One class per domain, mirroring `services/` in the Go SDK. |
| `sdk/src/main/java/.../internal/` | HTTP transport with retries, pagination, operation registry. |
| `sdk/src/main/java/.../exception/` | `DataAccessException` and its subclasses (the Go `types/errors.go`). |
| `sdk/src/main/java/.../types/` | Hand-written types (`FullName`, `SyncConfiguration`). The generated GraphQL types land here too. |
| `gradle/build-logic/` | The `sdk.java` convention plugin: Java 21 toolchain, Checkstyle, PMD, and the Collibra `com.collibra.gradle.plugins.java` plugin (Spotless/Palantir, Jacoco, publishing defaults). |

## How it relates to the Go SDK

* **One source of truth.** The GraphQL schema (`../internal/schema/schema.graphql`) and the operations
  (`../internal/schema/queries/*.graphql`) are shared. Gradle bundles the operations into the jar; at runtime
  `OperationRegistry` assembles each operation with the fragments it uses and adds `__typename` to every selection
  set, as genqlient does for Go, so that unions resolve to the right class.
* **Generated types.** `make gql-java` (`./gradlew :sdk:updateGeneratedSources`) generates the model classes from the schema with
  [Netflix DGS codegen](https://netflix.github.io/dgs/generating-code-from-schema/) (the version dgc-core uses) and copies
  them into `sdk/src/generated/java`. Builders are `Type.newBuilder().field(..)`; a field named `parent` is `_parent(..)` on the builder. Results that are unions (the
  `...Result` types with `PermissionDeniedError`, `NotFoundError`, ...) are interfaces; services branch on them with a
  pattern-matching `switch` and throw the matching exception.
* **Errors.** Go sentinel/typed errors map to unchecked exceptions: `NotFoundException`,
  `PermissionDeniedException`, `AlreadyExistsException`, `InvalidInputException`, `InvalidEmailException`,
  `ClientException` (transport and GraphQL errors) and `UnexpectedResponseException`.
* **Pagination.** Go's `iter.Seq2` becomes a lazy `java.util.stream.Stream`; pages load on demand.
* **No `context.Context`.** Calls are blocking; use the HTTP client's timeouts and thread interruption.

## Building

The wrapper uses the Collibra Gradle distribution, so the build needs the Collibra JFrog credentials
(`repositoryUsername` / `repositoryPassword` in `~/.gradle/gradle.properties`); in CI
`collibra/actions/general/setup` provides them.

```bash
./gradlew build        # compile, Spotless, Checkstyle, PMD, Javadoc, unit tests
./gradlew spotlessApply
./gradlew e2eTest      # needs COLLIBRA_URL, COLLIBRA_USER, COLLIBRA_PASSWORD
```

The build needs `../internal/schema/schema.graphql`. That file is gitignored: fetch it with `make fetch-schema` from
the repository root (needs `COLLIBRA_URL`, `COLLIBRA_USERNAME`, `COLLIBRA_PASSWORD`).

The Go tests are the reference for the Java tests; `TEST_PARITY.md` maps every Go test to its Java counterpart and lists the
known differences.

## Versioning

The Java SDK shares the Go SDK's version, taken from the repository's `vX.Y.Z` git tags. On a tagged commit the
version is the tag without the `v` (`v0.0.81` -> `0.0.81`); otherwise it is the next patch version of the latest tag
with `-SNAPSHOT`. Override with `-PforceVersion=x.y.z`. The tags must be fetched (`fetch-depth: 0` in CI); without
them the version is `0.0.0-SNAPSHOT`.

## Publishing

Pushing a `vX.Y.Z` tag runs `release.yml`, whose `publish-java` job runs `./gradlew build publish`. The Collibra java plugin
publishes `com.collibra.dataaccess:data-access-sdk:X.Y.Z` to the private Artifactory (plugin default repository
`collibra-ci`). There is no public (Maven Central) publication yet.
