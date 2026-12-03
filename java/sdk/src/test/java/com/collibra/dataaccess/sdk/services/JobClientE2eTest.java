package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.types.CapabilityStatus;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.Impact;
import com.collibra.dataaccess.sdk.types.Job;
import com.collibra.dataaccess.sdk.types.JobInput;
import com.collibra.dataaccess.sdk.types.JobStatus;
import com.collibra.dataaccess.sdk.types.JobsFilter;
import com.collibra.dataaccess.sdk.types.PermissionStatus;
import com.collibra.dataaccess.sdk.types.RequirementCheckInput;
import com.collibra.dataaccess.sdk.types.Subtask;
import com.collibra.dataaccess.sdk.types.SubtaskInput;
import com.collibra.dataaccess.sdk.types.SubtaskStatus;
import com.collibra.dataaccess.sdk.types.SyncerValidationInput;
import com.collibra.dataaccess.sdk.types.Task;
import com.collibra.dataaccess.sdk.types.TaskEventInput;
import com.collibra.dataaccess.sdk.types.TaskStatus;
import com.collibra.dataaccess.sdk.types.ValidationReportInput;

/**
 * Port of {@code job_test.go} ({@code JobServiceTestSuite}). The Go suite creates a data source in
 * {@code SetupSuite} and deletes it in {@code TearDownSuite}; the single Go test method {@code
 * TestJobs} consists of subtests that share state, which are ordered steps here. As in Go, a step
 * is skipped (assumption) when the state it depends on is missing.
 */
@Tag("e2e")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class JobClientE2eTest {
    private CollibraClient client;
    private DataSource createdDataSource;
    private JobClient jobClient;

    // State shared between the steps of TestJobs.
    private Job createdJob;
    private Task createdTask;
    private Subtask createdSubtask;

    @BeforeAll
    void setUp() throws IOException {
        client = E2eSupport.createClient();
        createdDataSource = DataSourceClientE2eTest.createDataSource(client.dataSource(), null);
        jobClient = client.job();
    }

    @AfterAll
    void tearDown() {
        try {
            client.dataSource().deleteDataSource(createdDataSource.getId());
        } finally {
            client.close();
        }
    }

    // TestJobs / "Create Job"
    @Test
    @Order(1)
    @DisplayName("TestJobs: Create Job")
    void testJobsCreateJob() {
        String datasourceId = createdDataSource.getId();
        var job = jobClient.createJob(JobInput.newBuilder()
                .dataSourceId(datasourceId)
                .eventTime(Instant.now())
                .build());
        assertThat(job).as("Created job is nil").isNotNull();
        assertThat(job.getDataSource().getId())
                .as("Data source ID does not match")
                .isEqualTo(datasourceId);
        assertThat(job.getJobId()).as("Created job ID is nil").isNotNull();
        assertThat(job.getStartTime()).as("Created job EventTime is nil").isNotNull();
        createdJob = job;
    }

    // TestJobs / "Get Job"
    @Test
    @Order(2)
    @DisplayName("TestJobs: Get Job")
    void testJobsGetJob() {
        Assumptions.assumeTrue(createdJob != null, "Skipping test as createdJob is nil");

        var job = jobClient.getJob(createdJob.getJobId());
        assertThat(job).as("Fetched job is nil").isNotNull();
        assertThat(job)
                .as("Job details do not match")
                .usingRecursiveComparison()
                .isEqualTo(createdJob);
    }

    // TestJobs / "Update Job"
    @Test
    @Order(3)
    @DisplayName("TestJobs: Update Job")
    void testJobsUpdateJob() {
        Assumptions.assumeTrue(createdJob != null, "Skipping test as createdJob is nil");

        var updatedJob = jobClient.updateJob(
                createdJob.getJobId(),
                JobInput.newBuilder()
                        .status(JobStatus.InProgress)
                        .eventTime(Instant.now())
                        .build());
        assertThat(updatedJob).as("Updated job is nil").isNotNull();
        assertThat(updatedJob.getStatus()).as("Job status was not updated").isEqualTo(JobStatus.InProgress);
        createdJob = updatedJob;
    }

    // TestJobs / "List Jobs" (skipped in the Go suite)
    @Test
    @Order(4)
    @DisplayName("TestJobs: List Jobs")
    @Disabled("Skipping until https://engineering-collibra.atlassian.net/browse/DEV-151222 implemented")
    void testJobsListJobs() {
        Assumptions.assumeTrue(createdJob != null, "Skipping test as createdJob is nil");

        boolean found = false;
        try (var jobs = jobClient.listJobs()) {
            for (var job : (Iterable<Job>) jobs::iterator) {
                assertThat(job).as("Listed job is nil in the response").isNotNull();
                // check if created job is in the list
                if (job.getJobId().equals(createdJob.getJobId())) {
                    assertThat(job)
                            .as("Listed job does not match the created job")
                            .usingRecursiveComparison()
                            .isEqualTo(createdJob);
                    found = true;
                }
            }
        }
        assertThat(found).as("Created job not found in the list").isTrue();
    }

    // TestJobs / "List Jobs With Job List Filter"
    @Test
    @Order(5)
    @DisplayName("TestJobs: List Jobs With Job List Filter")
    void testJobsListJobsWithJobListFilter() {
        Assumptions.assumeTrue(createdJob != null, "Skipping test as createdJob is nil");

        boolean found = false;
        try (var jobs = jobClient.listJobs(JobListOptions.withFilter(
                JobsFilter.newBuilder().dataSource(createdDataSource.getId()).build()))) {
            for (var job : (Iterable<Job>) jobs::iterator) {
                assertThat(job).as("Listed job is nil in the response").isNotNull();
                // check if created job is in the list
                if (job.getJobId().equals(createdJob.getJobId())) {
                    assertThat(job)
                            .as("Listed job does not match the created job")
                            .usingRecursiveComparison()
                            .isEqualTo(createdJob);
                    found = true;
                }
            }
        }
        assertThat(found).as("Created job not found in the list").isTrue();
    }

    // TestJobs / "Add Task Event"
    @Test
    @Order(6)
    @DisplayName("TestJobs: Add Task Event")
    void testJobsAddTaskEvent() {
        Assumptions.assumeTrue(createdJob != null, "Skipping test as createdJob is nil");

        var task = jobClient.addTaskEvent(TaskEventInput.newBuilder()
                .jobId(createdJob.getJobId())
                .jobType("IS")
                .status(TaskStatus.Started)
                .dataSourceId(createdDataSource.getId())
                .eventTime(Instant.now())
                .build());
        assertThat(task).as("Created task event is nil").isNotNull();
        assertThat(task.getStatus()).as("Created task event Status is nil").isNotNull();
        createdTask = task;
    }

    // TestJobs / "Get Task"
    @Test
    @Order(7)
    @DisplayName("TestJobs: Get Task")
    void testJobsGetTask() {
        Assumptions.assumeTrue(
                createdJob != null && createdTask != null, "Skipping test as createdJob or createdTask is nil");

        var task = jobClient.getTask(createdJob.getJobId(), "IS");
        assertThat(task).as("Fetched task is nil").isNotNull();
        assertThat(task)
                .as("Task details do not match")
                .usingRecursiveComparison()
                .isEqualTo(createdTask);
    }

    // TestJobs / "List Tasks Of Job"
    @Test
    @Order(8)
    @DisplayName("TestJobs: List Tasks Of Job")
    void testJobsListTasksOfJob() {
        Assumptions.assumeTrue(
                createdJob != null && createdTask != null, "Skipping test as createdJob or createdTask is nil");

        boolean found = false;
        try (var tasks = jobClient.listTasksOfJob(createdJob.getJobId())) {
            for (var task : (Iterable<Task>) tasks::iterator) {
                assertThat(task).as("Listed task is nil in the response").isNotNull();
                // check if created task is in the list
                if (task.getJobId().equals(createdTask.getJobId())
                        && task.getJobType().equals(createdTask.getJobType())) {
                    assertThat(task)
                            .as("Listed task does not match the created task")
                            .usingRecursiveComparison()
                            .isEqualTo(createdTask);
                    found = true;
                }
            }
        }
        assertThat(found).as("Created task not found in the list").isTrue();
    }

    // TestJobs / "Add Validation Report"
    @Test
    @Order(9)
    @DisplayName("TestJobs: Add Validation Report")
    void testJobsAddValidationReport() {
        Assumptions.assumeTrue(createdJob != null, "Skipping test as createdJob is nil");

        String reason = "missing SELECT on schema";
        var report = jobClient.addValidationReport(ValidationReportInput.newBuilder()
                .jobId(createdJob.getJobId())
                .dataSourceId(createdDataSource.getId())
                .eventTime(Instant.now())
                .globalChecks(List.of(RequirementCheckInput.newBuilder()
                        .status(PermissionStatus.GRANTED)
                        .impact(Impact.HARD_BLOCKER)
                        .build()))
                .syncers(List.of(SyncerValidationInput.newBuilder()
                        .syncer("grants")
                        .status(CapabilityStatus.DEGRADED)
                        .requirements(List.of(RequirementCheckInput.newBuilder()
                                .status(PermissionStatus.MISSING)
                                .impact(Impact.DISABLES_FEATURE)
                                .reason(reason)
                                .build()))
                        .build()))
                .build());
        assertThat(report).as("Validation report is nil").isNotNull();
        assertThat(report.getGlobalChecks()).hasSize(1);
        assertThat(report.getSyncers()).hasSize(1);
        assertThat(report.getSyncers().get(0).getSyncer()).isEqualTo("grants");
        assertThat(report.getSyncers().get(0).getStatus()).isEqualTo(CapabilityStatus.DEGRADED);
    }

    // TestJobs / "Add Subtask Event"
    @Test
    @Order(10)
    @DisplayName("TestJobs: Add Subtask Event")
    void testJobsAddSubtaskEvent() {
        Assumptions.assumeTrue(createdTask != null, "Skipping test as createdTask is nil");

        var subtask = jobClient.addSubtaskEvent(SubtaskInput.newBuilder()
                .jobId(createdTask.getJobId())
                .jobType(createdTask.getJobType())
                .status(SubtaskStatus.Started)
                .subtaskId("SampleSubtaskID")
                .eventTime(Instant.now())
                .build());
        assertThat(subtask).as("Created subtask event is nil").isNotNull();
        createdSubtask = subtask;
    }

    // TestJobs / "Get Subtask Of Task"
    @Test
    @Order(11)
    @DisplayName("TestJobs: Get Subtask Of Task")
    void testJobsGetSubtaskOfTask() {
        Assumptions.assumeTrue(
                createdTask != null && createdSubtask != null, "Skipping test as createdTask or createdSubtask is nil");

        var subtask = jobClient.getSubtaskOfTask(
                createdTask.getJobId(), createdTask.getJobType(), createdSubtask.getSubtaskId());
        assertThat(subtask).as("Fetched subtask is nil").isNotNull();
        assertThat(subtask)
                .as("Subtask details do not match")
                .usingRecursiveComparison()
                .isEqualTo(createdSubtask);
    }
}
