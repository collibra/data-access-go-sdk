package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.types.AccessControl;
import com.collibra.dataaccess.sdk.types.AccessControlAction;
import com.collibra.dataaccess.sdk.types.AccessControlDataSourceInput;
import com.collibra.dataaccess.sdk.types.AccessControlInput;
import com.collibra.dataaccess.sdk.types.AccessControlWhatDoByNameInput;
import com.collibra.dataaccess.sdk.types.AccessControlWhatInputDO;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.ExportAccessControl;
import com.collibra.dataaccess.sdk.types.JobInput;
import com.collibra.dataaccess.sdk.types.JobStatus;
import com.collibra.dataaccess.sdk.types.StartImportFlowInput;
import com.collibra.dataaccess.sdk.types.Subtask;
import com.collibra.dataaccess.sdk.types.SubtaskInput;
import com.collibra.dataaccess.sdk.types.SubtaskStatus;
import com.collibra.dataaccess.sdk.types.TaskEventInput;
import com.collibra.dataaccess.sdk.types.TaskStatus;
import com.collibra.dataaccess.sdk.types.User;
import com.collibra.dataaccess.sdk.types.UserInput;
import com.collibra.dataaccess.sdk.types.UserType;

/**
 * Port of {@code exporter_test.go} ({@code ExporterServiceTestSuite}). The fixtures of the Go
 * {@code SetupSuite} (data source with metadata, imported data objects, a user, an access control
 * and a job, task and subtask with a started import flow) are created in {@link #setUp()}; the
 * {@code TearDownSuite} is {@link #tearDown()}.
 */
@Tag("e2e")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ExporterClientE2eTest {
    private CollibraClient sdkClient;
    private DataSource createdDataSource;
    private User createdUser;
    private AccessControl createdAccessControl;
    private com.collibra.dataaccess.sdk.types.Job job;
    private Subtask subtask;
    private String jobType;

    /** Port of {@code createTestUser}. */
    private void createTestUser() {
        String userName = "Test User " + UUID.randomUUID();
        String userEmail = "test.user+" + UUID.randomUUID() + "@example.com";
        var user = sdkClient
                .user()
                .createUser(UserInput.newBuilder()
                        .name(userName)
                        .email(userEmail)
                        .type(UserType.Human)
                        .build());
        assertThat(user).as("Created user is nil").isNotNull();
        createdUser = user;
    }

    /** Port of {@code createAccessControl}. */
    private void createAccessControl() {
        String name = "Test Access Control " + UUID.randomUUID();
        String dataSource = createdDataSource.getId();
        var whatDataObjects = AccessControlWhatInputDO.newBuilder()
                .dataObjectByName(List.of(AccessControlWhatDoByNameInput.newBuilder()
                        .dataSource(dataSource)
                        .fullName("RAITO_DBT")
                        .build()))
                .build();
        var accessControl = sdkClient
                .accessControl()
                .createAccessControl(AccessControlInput.newBuilder()
                        .name(name)
                        .action(AccessControlAction.Grant)
                        .dataSources(List.of(AccessControlDataSourceInput.newBuilder()
                                .dataSource(dataSource)
                                .build()))
                        .whoItems(List.of(com.collibra.dataaccess.sdk.types.WhoItemInput.newBuilder()
                                .user(createdUser.getId())
                                .build()))
                        .whatDataObjects(List.of(whatDataObjects))
                        .build());
        assertThat(accessControl).as("Created access control is nil").isNotNull();
        createdAccessControl = accessControl;
    }

    @BeforeAll
    void setUp() throws Exception {
        sdkClient = E2eSupport.createClient();

        var dataSource = DataSourceClientE2eTest.createDataSource(sdkClient.dataSource(), null);
        createdDataSource =
                DataSourceClientE2eTest.setDataSourceMetadata(sdkClient.dataSource(), dataSource.getId(), null);
        // import data objects
        E2eImportHelper.importDataObjects(sdkClient, createdDataSource.getId());
        createTestUser();
        createAccessControl();

        // setup job -> task -> subtask
        var jobClient = sdkClient.job();
        assertThat(jobClient).as("Failed to create Job client").isNotNull();

        job = jobClient.createJob(JobInput.newBuilder()
                .dataSourceId(dataSource.getId())
                .status(JobStatus.Started)
                .eventTime(Instant.now())
                .build());
        jobType = "DA";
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
                .subtaskId("AccessControlFeedbackImport")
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
    void testExportAccessControls() {
        verifyExportAccessControls(new ExportOptions());
    }

    @Test
    void testExportAccessControlsWithExportOutOfSyncOnly() {
        verifyExportAccessControls(ExportOptions.outOfSyncOnly());
    }

    /** Helper function to reduce code duplication in the above tests. */
    private void verifyExportAccessControls(ExportOptions options) {
        var exporter = sdkClient.exporter();
        assertThat(exporter).as("Failed to create Exporter client").isNotNull();

        exporter.startExportFlow(subtask.getFlowId(), options);

        boolean found = false;
        try (var items = exporter.fetchExportAccessControls(subtask.getFlowId())) {
            for (var item : (Iterable<com.collibra.dataaccess.sdk.types.ExportedItem>) items::iterator) {
                assertThat(item).as("Exported access control is nil").isNotNull();
                if (item instanceof ExportAccessControl ac && ac.getId().equals(createdAccessControl.getId())) {
                    assertThat(ac.getName()).isEqualTo(createdAccessControl.getName());
                    assertThat(ac.getAction()).isEqualTo(createdAccessControl.getAction());
                    found = true;
                }
            }
        }
        assertThat(found).as("Failed to find exported access control").isTrue();

        exporter.finishExportFlow(subtask.getFlowId(), Instant.now());
    }
}
