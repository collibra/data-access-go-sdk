package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.internal.Json;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.ImportCommand;
import com.collibra.dataaccess.sdk.types.ImportCommands;
import com.collibra.dataaccess.sdk.types.Job;
import com.collibra.dataaccess.sdk.types.JobInput;
import com.collibra.dataaccess.sdk.types.JobStatus;
import com.collibra.dataaccess.sdk.types.StartImportFlowInput;
import com.collibra.dataaccess.sdk.types.Subtask;
import com.collibra.dataaccess.sdk.types.SubtaskInput;
import com.collibra.dataaccess.sdk.types.SubtaskStatus;
import com.collibra.dataaccess.sdk.types.TaskEventInput;
import com.collibra.dataaccess.sdk.types.TaskStatus;
import com.collibra.dataaccess.sdk.types.UserImport;
import com.fasterxml.jackson.core.type.TypeReference;

/**
 * Port of {@code importer_test.go} ({@code ImporterServiceTestSuite}). The Go {@code SetupSuite}
 * (data source, job, task, subtask and started import flow) is {@link #setUp()}; {@code
 * TearDownSuite} is {@link #tearDown()}.
 */
@Tag("e2e")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ImporterClientE2eTest {
    private CollibraClient sdkClient;
    private DataSource createdDataSource;
    private Job job;
    private Subtask subtask;
    private String jobType;

    /** Port of {@code constructCommandFromUsersTestFile}. */
    private static List<ImportCommand> constructCommandFromUsersTestFile() throws IOException {
        List<UserImport> users;
        try (InputStream in = ImporterClientE2eTest.class.getResourceAsStream("/testdata/test_users.json")) {
            users = Json.MAPPER.readValue(in, new TypeReference<>() {});
        }
        return users.stream()
                .map(u -> ImportCommand.newBuilder().upsertUser(u).build())
                .toList();
    }

    @BeforeAll
    void setUp() throws IOException {
        sdkClient = E2eSupport.createClient();

        var dataSource = DataSourceClientE2eTest.createDataSource(sdkClient.dataSource(), null);
        createdDataSource = dataSource;

        // setup job -> task -> subtask
        var jobClient = sdkClient.job();
        assertThat(jobClient).as("Failed to create Job client").isNotNull();

        job = jobClient.createJob(JobInput.newBuilder()
                .dataSourceId(dataSource.getId())
                .status(JobStatus.Started)
                .eventTime(Instant.now())
                .build());
        jobType = "IS";
        // start task
        jobClient.addTaskEvent(TaskEventInput.newBuilder()
                .dataSourceId(dataSource.getId())
                .jobId(job.getJobId())
                .jobType(jobType)
                .status(TaskStatus.Started)
                .eventTime(Instant.now())
                .build());

        // start subtask
        var created = jobClient.addSubtaskEvent(SubtaskInput.newBuilder()
                .dataSourceId(dataSource.getId())
                .jobId(job.getJobId())
                .jobType(jobType)
                .subtaskId("UserImport")
                .status(SubtaskStatus.Started)
                .eventTime(Instant.now())
                .build());
        assertThat(created).isNotNull();

        // start import flow
        subtask = sdkClient
                .importer()
                .startImportFlow(StartImportFlowInput.newBuilder()
                        .jobId(job.getJobId())
                        .taskId(jobType)
                        .subtaskId(created.getSubtaskId())
                        .build());
        assertThat(subtask).isNotNull();
    }

    @AfterAll
    void tearDown() {
        try {
            E2eImportHelper.tearDownFinishJobAndTaskDeleteDataSource(
                    sdkClient, subtask.getFlowId(), createdDataSource.getId(), jobType, job.getJobId());
        } finally {
            sdkClient.close();
        }
    }

    @Test
    void testImportHeartbeat() {
        var heartbeat = sdkClient.importer().importHeartbeat(subtask.getFlowId());

        assertThat(heartbeat).as("Import heartbeat returned nil subtask").isNotNull();
        assertThat(heartbeat)
                .as("Import heartbeat subtask does not match original subtask")
                .usingRecursiveComparison()
                .isEqualTo(subtask);
    }

    @Test
    void testSupportedAgentVersions() {
        var versions = sdkClient.importer().supportedAgentVersion();

        assertThat(versions.getSupportedVersions())
                .as("Supported agent versions is empty")
                .isNotEmpty();
    }

    @Test
    void testSubmitImportObjects() throws IOException {
        var commands = constructCommandFromUsersTestFile();
        var submitted = sdkClient
                .importer()
                .submitImportObjects(ImportCommands.newBuilder()
                        .flowId(subtask.getFlowId())
                        .commands(commands)
                        .build());

        assertThat(submitted).as("Submitted commands is nil").isNotNull();
        assertThat(submitted.getSubmitted())
                .as("Submitted commands length does not match")
                .isEqualTo(commands.size());
    }

    @Test
    void testFinishImportFlow() {
        var jobClient = sdkClient.job();
        var importerClient = sdkClient.importer();

        // Subtest "Finish Import Flow"
        var started = startFlowOnFreshDataSource(jobClient, importerClient, "FinishFlowTest");
        try {
            importerClient.finishImportFlow(started.subtask().getFlowId());
        } finally {
            started.cleanup().run();
        }

        // Subtest "Finish Import Flow With Skip Cleanup"
        var startedSkip = startFlowOnFreshDataSource(jobClient, importerClient, "FinishFlowSkipCleanupTest");
        try {
            importerClient.finishImportFlow(
                    startedSkip.subtask().getFlowId(), FinishImportFlowOptions.withSkipCleanup(true));
        } finally {
            startedSkip.cleanup().run();
        }
    }

    /** A started import flow and the cleanup that deletes its data source. */
    private record StartedFlow(Subtask subtask, Runnable cleanup) {}

    /**
     * Each sub-run needs its own data source: a finished flow leaves the job in a non-terminal state,
     * so the server rejects new job creation on the same data source.
     */
    private StartedFlow startFlowOnFreshDataSource(
            JobClient jobClient, ImporterClient importerClient, String subtaskId) {
        var ds = DataSourceClientE2eTest.createDataSource(sdkClient.dataSource(), null);
        String dsId = ds.getId();
        Runnable cleanup = () -> {
            try {
                sdkClient.dataSource().deleteDataSource(dsId);
            } catch (RuntimeException ignored) {
                // the Go helper ignores errors of the cleanup
            }
        };

        var newJob = jobClient.createJob(JobInput.newBuilder()
                .dataSourceId(dsId)
                .eventTime(Instant.now())
                .build());
        var task = jobClient.addTaskEvent(TaskEventInput.newBuilder()
                .dataSourceId(dsId)
                .jobId(newJob.getJobId())
                .jobType(jobType)
                .status(TaskStatus.Started)
                .eventTime(Instant.now())
                .build());
        var subtask2 = jobClient.addSubtaskEvent(SubtaskInput.newBuilder()
                .dataSourceId(dsId)
                .jobId(newJob.getJobId())
                .jobType(jobType)
                .subtaskId(subtaskId)
                .status(SubtaskStatus.Started)
                .eventTime(Instant.now())
                .build());
        var started = importerClient.startImportFlow(StartImportFlowInput.newBuilder()
                .jobId(newJob.getJobId())
                .taskId(task.getJobType())
                .subtaskId(subtask2.getSubtaskId())
                .build());
        assertThat(started.getFlowId())
                .as("Flow ID is nil after StartImportFlow")
                .isNotNull();
        return new StartedFlow(started, cleanup);
    }
}
