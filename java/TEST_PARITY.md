# Go ↔ Java test parity

The Go tests are the reference. This file maps every Go test to the Java test that mirrors it. Java adds
tests of its own (hermetic WireMock tests per service method, schema validation of every operation); those are
listed at the end and have no Go counterpart.

* **e2e** classes are tagged `e2e`, need a live server (`COLLIBRA_URL`, `COLLIBRA_USER`, `COLLIBRA_PASSWORD`) and
  run with `./gradlew e2eTest`. They compile with every build, but they have **not been run against a server**.
* Go subtests (`suite.Run` / `t.Run`) that share state are steps of one Java method, with the Go subtest name in a
  comment or `@DisplayName`. Where the Go subtests are independent, or Java reports them separately, the table says so.
* Shared helpers: `E2eImportHelper` ports `services/import_helper_test.go` (`submitObjects`,
  `completeStreamingSubtask`, `tearDown…`) and the Go `importDataObjects`.

Java test paths are relative to `sdk/src/test/java/com/collibra/dataaccess/sdk/`.

## Core (`client_test.go`, `internal/`)

| Go | Java |
| --- | --- |
| `client_test.go` `TestEmptyURL`, `TestRelativeURL` | `CollibraClientTest#rejectsBadUrls` |
| `TestMissingHost` | `CollibraClientTest#rejectsUrlWithoutHost` |
| `TestDataAccessPathAppended`, `…NotDoubledWithTrailingSlash`, `…WithoutTrailingSlash` | `CollibraClientTest#dataAccessPath…` (three tests, real request to a stub server) |
| `internal/client_test.go` `TestCreateHttpClient` | `internal/HttpTransportTest#createHttpClient` (Go asserts the transport type, which has no Java analogue) |
| `TestBasicAuth`, `TestNoBasicAuth` | `HttpTransportTest#basicAuth`, `#noBasicAuth` |
| `TestSdkHeaderTransport_RoundTrip`, `…GetVersion_Sanity` | `HttpTransportTest#sdkUserAgent` (+ `#userAgentCanBeOverridden`) |
| `TestRetryBehavior` | `HttpTransportTest#retryBehavior` |
| `internal/auth_test.go` `TestBasicAuthRoundTripper_RoundTrip`, `…PreservesHeaders` | `HttpTransportTest#basicAuth`, `#basicAuthPreservesHeaders` |
| `internal/pagination_test.go` `Success`, `LoadPageError`, `EdgeFnError` | `internal/PaginationExecutorTest#success`, `#loadPageError`, `#edgeFnError` |
| `…ExecutorCancel` (context cancelled after 5 items) | `PaginationExecutorTest#executorCancel` (thread interrupted after 5 items) |

## Services

| Go | Java |
| --- | --- |
| `access_control_test.go` | `services/AccessControlClientE2eTest` — every Go test method and subtest. `TestAccessControls` and the who/what-list subtests are steps of one method each. |
| `access_request_test.go` `TestCreateAccessRequest` | `AccessRequestClientE2eTest#createAccessRequest` |
| `data_object_test.go` | `DataObjectClientE2eTest` — `dataObjects` (3 steps), `getDataObjectAccessListNotFound`, `getDataObjectIdByNameErrors` (2 steps) |
| `site_test.go` `Test_NextSyncJobForEdgeDataSource` | `SiteServiceE2eTest#nextSyncJobForEdgeDataSource` |
| `site_marshal_test.go` (both tests) | `SiteMarshalTest` |
| `job_test.go` `TestJobs` (12 subtests) | `JobClientE2eTest` — ordered methods `testJobs…`, one per Go subtest. *List Jobs* is `@Disabled` for the same reason as in Go (DEV-151222). |
| `exporter_test.go` | `ExporterClientE2eTest` — `testExportAccessControls`, `…WithExportOutOfSyncOnly` |
| `importer_test.go` | `ImporterClientE2eTest` — `testImportHeartbeat`, `testSupportedAgentVersions`, `testSubmitImportObjects`, `testFinishImportFlow` (its two independent Go subtests are two blocks of one method) |
| `roles_test.go` | `RoleClientE2eTest` — one method per Go test; fixtures created as in Go |
| `grant_category_test.go` | `GrantCategoryClientE2eTest#testGrantCategory` (Create, Get, Update, List, Delete as steps) |
| `user_test.go` | `UserClientE2eTest` — one method per Go test. Update-non-existent-user expects Go's wording, `unexpected result type`. |
| `data_source_test.go` | `DataSourceClientE2eTest` — `testDataSources` (all steps in Go order), `getUnexistingDataSource`, `deleteNonExistentDataSource` |
| `data_source_options_test.go` | `services/DataSourceOptionsTest` |
| `data_source_marshal_test.go` | `services/MarshalSyncParameterValuesTest` |

## Known differences

* **Combined steps.** Where Go has several subtests, Java runs them as steps of one method (access control, data
  objects, data sources, users, grant categories, roles). A failing step therefore stops the remaining steps of that
  method; Go would report each subtest on its own. The Job tests are separate ordered methods.
* **Skips.** Go's `t.Skip` guards are `Assumptions`. Inside a combined method they skip the whole method.
* **Data source cleanup.** `testDataSources` also deletes the extra parent data source that the Go test leaves behind.
* **`UnexpectedResponseException`.** The user service uses Go's wording (`unexpected result type`) through
  `UnexpectedResponseException.unexpectedResultType`; every other service says `unexpected response type`, as Go does.
* **Cancellation.** Go cancels a `context.Context`; Java interrupts the thread, which stops pagination with a
  `ClientException`.
* **Not run.** No Java e2e test has been executed against a real server.

## Java-only tests

* Hermetic WireMock tests for every service method: success and each error variant, request variables, pagination
  cursors, retries and timeouts (`*ClientTest`, `internal/RetryTest`, `internal/HttpTransportTest`).
* `internal/OperationRegistryTest`: every bundled operation is valid against `schema.graphql`; fragment assembly,
  `__typename` injection and alias stripping.
* `types/FullNameTest`, `types/SyncConfigurationTest`, `internal/PaginationTest`.

Tests that start a stub server use `TestServers`, which binds to `127.0.0.1` and retries on a port clash: other
loopback listeners (SSH tunnels, proxies) can otherwise share a port with a wildcard-bound server and receive the
test's requests.
