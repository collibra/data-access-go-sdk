package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import java.time.Instant;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.DataAccessException;
import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.CapabilityStatus;
import com.collibra.dataaccess.sdk.types.EndOfTargetsSyncInput;
import com.collibra.dataaccess.sdk.types.JobInput;
import com.collibra.dataaccess.sdk.types.JobStatus;
import com.collibra.dataaccess.sdk.types.JobsFilter;
import com.collibra.dataaccess.sdk.types.SubtaskInput;
import com.collibra.dataaccess.sdk.types.TaskEventInput;
import com.collibra.dataaccess.sdk.types.ValidationReportInput;

class JobClientTest extends WireMockSupport {
    private static final String JOB = "{\"__typename\":\"Job\",\"jobId\":\"j1\",\"status\":\"Started\"}";
    private static final String TASK =
            "{\"__typename\":\"Task\",\"jobId\":\"j1\",\"jobType\":\"IS\",\"status\":\"Started\"}";

    private void verifyRequest(String operation, String variablesJson) {
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"%s\",\"variables\":%s}".formatted(operation, variablesJson),
                        true,
                        true)));
    }

    @Test
    void getJobReturnsJob() {
        respondWithData("{\"job\": " + JOB + "}");

        var job = client.job().getJob("j1");

        assertThat(job.getJobId()).isEqualTo("j1");
        assertThat(job.getStatus()).isEqualTo(JobStatus.Started);
        verifyRequest("GetJob", "{\"id\":\"j1\"}");
    }

    @Test
    void getJobFailsWithoutResult() {
        respondWithData("{\"job\": null}");

        assertThatThrownBy(() -> client.job().getJob("j1")).isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void listJobsStreamsAllPagesWithCursorAndFilter() {
        server.stubFor(com.github.tomakehurst.wiremock.client.WireMock.post(urlEqualTo(ENDPOINT))
                .withRequestBody(
                        com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath("$.variables[?(!(@.after))]"))
                .willReturn(com.github.tomakehurst.wiremock.client.WireMock.aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":{\"jobs\":{\"__typename\":\"JobConnection\","
                                + "\"pageInfo\":{\"hasNextPage\":true},"
                                + "\"edges\":[{\"cursor\":\"c1\",\"node\":"
                                + JOB
                                + "}]}}}")));
        server.stubFor(com.github.tomakehurst.wiremock.client.WireMock.post(urlEqualTo(ENDPOINT))
                .withRequestBody(com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath(
                        "$.variables.after", com.github.tomakehurst.wiremock.client.WireMock.equalTo("c1")))
                .willReturn(com.github.tomakehurst.wiremock.client.WireMock.aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":{\"jobs\":{\"__typename\":\"JobConnection\","
                                + "\"pageInfo\":{\"hasNextPage\":false},"
                                + "\"edges\":[{\"cursor\":\"c2\",\"node\":null},{\"cursor\":\"c3\",\"node\":"
                                + JOB.replace("j1", "j2")
                                + "}]}}}")));

        var jobs = client.job()
                .listJobs(JobListOptions.withFilter(
                        JobsFilter.newBuilder().dataSource("ds1").build()))
                .toList();

        assertThat(jobs).extracting("jobId").containsExactly("j1", "j2");
        verifyRequest("ListJobs", "{\"filter\":{\"dataSource\":\"ds1\"},\"limit\":25}");
        verifyRequest("ListJobs", "{\"after\":\"c1\",\"limit\":25}");
    }

    @Test
    void listJobsMapsErrors() {
        respondWithData("{\"jobs\":{\"__typename\":\"PermissionDeniedError\",\"message\":\"nope\"}}");
        assertThatThrownBy(() -> client.job().listJobs().toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listJobs: nope");

        respondWithData("{\"jobs\":{\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}");
        assertThatThrownBy(() -> client.job().listJobs().toList()).isInstanceOf(InvalidInputException.class);

        respondWithData("{\"jobs\":{\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}");
        assertThatThrownBy(() -> client.job().listJobs().toList())
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEmpty();
                    assertThat(e.getType()).isEqualTo("NotFoundError");
                    assertThat(e.getServerMessage()).isEqualTo("gone");
                });
    }

    @Test
    void getTaskReturnsTask() {
        respondWithData("{\"jobTask\": " + TASK + "}");

        var task = client.job().getTask("j1", "IS");

        assertThat(task.getJobType()).isEqualTo("IS");
        verifyRequest("GetTask", "{\"jobId\":\"j1\",\"taskType\":\"IS\"}");
    }

    @Test
    void listTasksOfJobStreamsTasks() {
        respondWithData("{\"job\":{\"__typename\":\"Job\",\"tasks\":{\"__typename\":\"TaskConnection\","
                + "\"pageInfo\":{\"hasNextPage\":false},"
                + "\"edges\":[{\"cursor\":\"c1\",\"node\":"
                + TASK
                + "}]}}}");

        var tasks = client.job().listTasksOfJob("j1").toList();

        assertThat(tasks).singleElement().satisfies(t -> assertThat(t.getJobId())
                .isEqualTo("j1"));
        verifyRequest("ListTasksOfJob", "{\"jobId\":\"j1\",\"limit\":25}");
    }

    @Test
    void listTasksOfJobMapsErrors() {
        respondWithData("{\"job\":{\"tasks\":{\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}}");
        assertThatThrownBy(() -> client.job().listTasksOfJob("j1").toList())
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("j1"));

        respondWithData("{\"job\":{\"tasks\":{\"__typename\":\"PermissionDeniedError\",\"message\":\"no\"}}}");
        assertThatThrownBy(() -> client.job().listTasksOfJob("j1").toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listTasksOfJob: no");

        respondWithData("{\"job\":{\"tasks\":{\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}}");
        assertThatThrownBy(() -> client.job().listTasksOfJob("j1").toList()).isInstanceOf(InvalidInputException.class);
    }

    @Test
    void getSubtaskOfTaskReturnsSubtask() {
        respondWithData("{\"jobSubtask\":{\"__typename\":\"Subtask\",\"jobId\":\"j1\",\"jobType\":\"IS\","
                + "\"subtaskId\":\"s1\",\"flowClosed\":true}}");

        var subtask = client.job().getSubtaskOfTask("j1", "IS", "s1");

        assertThat(subtask.getSubtaskId()).isEqualTo("s1");
        assertThat(subtask.getFlowClosed()).isTrue();
        verifyRequest("GetSubtaskOfTask", "{\"jobId\":\"j1\",\"taskType\":\"IS\",\"subtaskId\":\"s1\"}");
    }

    @Test
    void createAndUpdateJob() {
        respondWithData("{\"createJob\": " + JOB + ", \"updateJob\": " + JOB + "}");
        var input = JobInput.newBuilder()
                .dataSourceId("ds1")
                .eventTime(Instant.EPOCH)
                .build();

        assertThat(client.job().createJob(input).getJobId()).isEqualTo("j1");
        assertThat(client.job().updateJob("j1", input).getJobId()).isEqualTo("j1");

        verifyRequest("CreateJob", "{\"input\":{\"dataSourceId\":\"ds1\",\"eventTime\":\"1970-01-01T00:00:00Z\"}}");
        verifyRequest(
                "UpdateJob",
                "{\"id\":\"j1\",\"input\":{\"dataSourceId\":\"ds1\",\"eventTime\":\"1970-01-01T00:00:00Z\"}}");
    }

    @Test
    void addTaskEventReturnsTask() {
        respondWithData("{\"addTaskEvent\": " + TASK + "}");
        var input = new TaskEventInput();
        input.setJobId("j1");

        assertThat(client.job().addTaskEvent(input).getJobId()).isEqualTo("j1");
        verifyRequest("AddTaskEvent", "{\"input\":{\"jobId\":\"j1\"}}");
    }

    @Test
    void addSubtaskEventReturnsSubtask() {
        respondWithData("{\"addSubtaskEvent\":{\"__typename\":\"Subtask\",\"jobId\":\"j1\",\"subtaskId\":\"s1\"}}");
        var input = new SubtaskInput();
        input.setSubtaskId("s1");

        assertThat(client.job().addSubtaskEvent(input).getSubtaskId()).isEqualTo("s1");
        verifyRequest("AddSubtaskEvent", "{\"input\":{\"subtaskId\":\"s1\"}}");
    }

    @Test
    void addValidationReportReturnsReport() {
        respondWithData("""
        {"addValidationReport": {"__typename": "ValidationReport", "globalChecks": [],
          "syncers": [{"__typename": "SyncerValidation", "syncer": "grants", "status": "DEGRADED"}]}}
        """);
        var input = new ValidationReportInput();
        input.setJobId("j1");

        var report = client.job().addValidationReport(input);

        assertThat(report.getSyncers()).singleElement().satisfies(s -> {
            assertThat(s.getSyncer()).isEqualTo("grants");
            assertThat(s.getStatus()).isEqualTo(CapabilityStatus.DEGRADED);
        });
        verifyRequest("AddValidationReport", "{\"input\":{\"jobId\":\"j1\"}}");
    }

    @Test
    void addValidationReportMapsErrors() {
        var input = new ValidationReportInput();
        input.setJobId("j1");

        respondWithData("{\"addValidationReport\": null}");
        assertThatThrownBy(() -> client.job().addValidationReport(input))
                .isInstanceOf(ClientException.class)
                .hasMessage("client error: no response from addValidationReport");

        respondWithData("{\"addValidationReport\":{\"__typename\":\"PermissionDeniedError\",\"message\":\"no\"}}");
        assertThatThrownBy(() -> client.job().addValidationReport(input))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for addValidationReport: no");

        respondWithData("{\"addValidationReport\":{\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}");
        assertThatThrownBy(() -> client.job().addValidationReport(input))
                .isInstanceOf(InvalidInputException.class)
                .hasMessage("invalid input: bad");

        respondWithData("{\"addValidationReport\":{\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}");
        assertThatThrownBy(() -> client.job().addValidationReport(input))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("j1"));
    }

    @Test
    void endOfTargetsSyncSucceeds() {
        respondWithData("{\"endOfTargetsSync\":{\"__typename\":\"EndOfTargetsSync\",\"success\":true}}");

        client.job().endOfTargetsSync(new EndOfTargetsSyncInput());
    }

    @Test
    void endOfTargetsSyncFailsWhenNotSuccessful() {
        respondWithData("{\"endOfTargetsSync\":{\"__typename\":\"EndOfTargetsSync\",\"success\":false}}");
        assertThatThrownBy(() -> client.job().endOfTargetsSync(new EndOfTargetsSyncInput()))
                .isInstanceOf(DataAccessException.class)
                .hasMessage("end of targets sync failed");

        respondWithData("{\"endOfTargetsSync\":{\"__typename\":\"EndOfTargetsSync\"}}");
        assertThatThrownBy(() -> client.job().endOfTargetsSync(new EndOfTargetsSyncInput()))
                .hasMessage("end of targets sync failed");
    }

    @Test
    void endOfTargetsSyncMapsOtherResults() {
        respondWithData("{\"endOfTargetsSync\":{\"__typename\":\"PermissionDeniedError\",\"message\":\"no\"}}");
        assertThatThrownBy(() -> client.job().endOfTargetsSync(new EndOfTargetsSyncInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for endOfTargetsSync: no");

        respondWithData("{\"endOfTargetsSync\":null}");
        assertThatThrownBy(() -> client.job().endOfTargetsSync(new EndOfTargetsSyncInput()))
                .isInstanceOf(ClientException.class)
                .hasMessage("client error: no response from endOfTargetsSync");
    }
}
