package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.internal.Json;
import com.collibra.dataaccess.sdk.types.DataObjectImport;
import com.collibra.dataaccess.sdk.types.ImportCommand;
import com.collibra.dataaccess.sdk.types.ImportCommands;
import com.collibra.dataaccess.sdk.types.ImportFlowOptions;
import com.collibra.dataaccess.sdk.types.JobInput;
import com.collibra.dataaccess.sdk.types.JobStatus;
import com.collibra.dataaccess.sdk.types.StartImportFlowInput;
import com.collibra.dataaccess.sdk.types.SubtaskInput;
import com.collibra.dataaccess.sdk.types.SubtaskStatus;
import com.collibra.dataaccess.sdk.types.TaskEventInput;
import com.collibra.dataaccess.sdk.types.TaskStatus;
import com.fasterxml.jackson.core.type.TypeReference;

/**
 * Port of {@code import_helper_test.go}: imports objects into a data source through a job, and
 * tears the job and data source down again. Used by the end-to-end tests.
 */
final class E2eImportHelper {
    private static final Duration TIMEOUT = Duration.ofMinutes(8);
    private static final Duration POLL_INTERVAL = Duration.ofSeconds(5);
    private static final Duration INITIAL_DELAY = Duration.ofSeconds(30);

    private E2eImportHelper() {}

    /**
     * Waits for the streaming subtask's flow to close, then completes the subtask.
     *
     * @throws AssertionError when the subtask does not complete in time
     */
    static void completeStreamingSubtask(
            JobClient jobClient, String jobId, String jobType, String subtaskId, String dataSourceId)
            throws InterruptedException {
        Instant deadline = Instant.now().plus(TIMEOUT);
        Thread.sleep(INITIAL_DELAY);
        while (true) {
            if (Instant.now().isAfter(deadline)) {
                throw new AssertionError(
                        "timeout: subtask with ID %s did not complete in expected time".formatted(subtaskId));
            }
            var subtask = jobClient.getSubtaskOfTask(jobId, jobType, subtaskId);
            if (Boolean.TRUE.equals(subtask.getFlowClosed())) {
                jobClient.addSubtaskEvent(SubtaskInput.newBuilder()
                        .jobId(jobId)
                        .dataSourceId(dataSourceId)
                        .jobType(jobType)
                        .subtaskId(subtaskId)
                        .status(SubtaskStatus.Completed)
                        .eventTime(Instant.now())
                        .build());
                return;
            }
            Thread.sleep(POLL_INTERVAL);
        }
    }

    /**
     * Imports the data objects of {@code /testdata/test_data_objects.json} (a JSON array of {@code
     * DataObjectImport}) into the data source as upsert commands, through a job, a task, a subtask
     * and an import flow. Port of the Go {@code importDataObjects}.
     */
    static void importDataObjects(CollibraClient client, String dataSourceId) throws IOException, InterruptedException {
        List<DataObjectImport> dataObjects;
        try (InputStream in = E2eImportHelper.class.getResourceAsStream("/testdata/test_data_objects.json")) {
            assertThat(in).as("Failed to read data objects file").isNotNull();
            dataObjects = Json.MAPPER.readValue(in, new TypeReference<List<DataObjectImport>>() {});
        }

        List<ImportCommand> commands = new ArrayList<>(dataObjects.size());
        for (DataObjectImport dataObject : dataObjects) {
            commands.add(ImportCommand.newBuilder().upsertDataObject(dataObject).build());
        }

        submitObjects(client.job(), client.importer(), dataSourceId, "DS", "DataObjectImport", commands);
    }

    /** Imports the commands into the data source through a new job, and completes the job. */
    static void submitObjects(
            JobClient jobClient,
            ImporterClient importer,
            String dataSourceId,
            String jobType,
            String subtaskId,
            List<ImportCommand> commands)
            throws InterruptedException {
        var job = jobClient.createJob(JobInput.newBuilder()
                .dataSourceId(dataSourceId)
                .eventTime(Instant.now())
                .build());

        var task = jobClient.addTaskEvent(TaskEventInput.newBuilder()
                .jobId(job.getJobId())
                .dataSourceId(dataSourceId)
                .jobType(jobType)
                .status(TaskStatus.Started)
                .eventTime(Instant.now())
                .build());

        var subtask = jobClient.addSubtaskEvent(SubtaskInput.newBuilder()
                .jobId(job.getJobId())
                .dataSourceId(dataSourceId)
                .jobType(jobType)
                .subtaskId(subtaskId)
                .status(SubtaskStatus.Started)
                .eventTime(Instant.now())
                .build());

        subtask = importer.startImportFlow(StartImportFlowInput.newBuilder()
                .jobId(job.getJobId())
                .taskId(task.getJobType())
                .subtaskId(subtask.getSubtaskId())
                .options(ImportFlowOptions.newBuilder()
                        .tagSourcesScope(List.of("Snowflake"))
                        .build())
                .build());

        importer.submitImportObjects(ImportCommands.newBuilder()
                .flowId(subtask.getFlowId())
                .commands(commands)
                .build());

        importer.finishImportFlow(subtask.getFlowId());

        completeStreamingSubtask(jobClient, job.getJobId(), task.getJobType(), subtask.getSubtaskId(), dataSourceId);

        jobClient.addTaskEvent(TaskEventInput.newBuilder()
                .jobId(job.getJobId())
                .dataSourceId(dataSourceId)
                .jobType(jobType)
                .status(TaskStatus.Completed)
                .eventTime(Instant.now())
                .build());

        var updated = jobClient.updateJob(
                job.getJobId(),
                JobInput.newBuilder()
                        .dataSourceId(dataSourceId)
                        .status(JobStatus.Completed)
                        .eventTime(Instant.now())
                        .build());
        assertThat(updated).as("Job update result is nil").isNotNull();
    }

    /** Port of {@code TearDown_FinishJobAndTask_DeleteDataSource}. */
    static void tearDownFinishJobAndTaskDeleteDataSource(
            CollibraClient client, UUID flowId, String dataSourceId, String jobType, String jobId) {
        client.importer().finishImportFlow(flowId);

        var jobClient = client.job();
        jobClient.addSubtaskEvent(SubtaskInput.newBuilder()
                .dataSourceId(dataSourceId)
                .jobId(jobId)
                .jobType(jobType)
                .subtaskId("UserImport")
                .status(SubtaskStatus.Completed)
                .eventTime(Instant.now())
                .build());

        jobClient.addTaskEvent(TaskEventInput.newBuilder()
                .dataSourceId(dataSourceId)
                .jobId(jobId)
                .jobType(jobType)
                .status(TaskStatus.Started)
                .eventTime(Instant.now())
                .build());

        client.dataSource().deleteDataSource(dataSourceId);
    }
}
