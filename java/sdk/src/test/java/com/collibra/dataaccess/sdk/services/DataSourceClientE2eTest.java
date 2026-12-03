package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.internal.Json;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.DataSourceFilterInput;
import com.collibra.dataaccess.sdk.types.DataSourceInput;
import com.collibra.dataaccess.sdk.types.DataSourceMetaDataInput;
import com.collibra.dataaccess.sdk.types.DataSourceOrderByInput;
import com.collibra.dataaccess.sdk.types.DataSourceSyncRequest;
import com.collibra.dataaccess.sdk.types.DataSourceSyncScheduleInput;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.SyncParameterValueInput;
import com.collibra.dataaccess.sdk.types.SyncParameterValuesInput;

/** End-to-end tests of {@link DataSourceClient}, ported from the Go data source test suite. */
@Tag("e2e")
class DataSourceClientE2eTest {
    private static CollibraClient sdkClient;
    private static DataSourceClient dataSourceClient;
    private static DataSourceMetaDataInput metadata;

    @BeforeAll
    static void setUp() throws IOException {
        sdkClient = E2eSupport.createClient();
        dataSourceClient = sdkClient.dataSource();
        metadata = readDataSourceMetadata();
    }

    @AfterAll
    static void tearDown() {
        sdkClient.close();
    }

    static DataSourceMetaDataInput readDataSourceMetadata() throws IOException {
        try (InputStream in = DataSourceClientE2eTest.class.getResourceAsStream("/testdata/test_data_source.json")) {
            return Json.MAPPER.readValue(in, DataSourceMetaDataInput.class);
        }
    }

    static DataSource createDataSource(DataSourceClient client, DataSourceInput input) {
        if (input == null) {
            String name = "Test Data Source " + UUID.randomUUID();
            input = new DataSourceInput();
            input.setName(name);
            input.setDescription(name + " Description");
        }
        DataSource dataSource = client.createDataSource(input);
        assertThat(dataSource)
                .as("Failed to create data source with name %s", input.getName())
                .isNotNull();
        return dataSource;
    }

    static DataSource setDataSourceMetadata(
            DataSourceClient client, String dataSourceId, DataSourceMetaDataInput metadata) throws IOException {
        assertThat(dataSourceId).isNotNull();
        DataSourceMetaDataInput effective = metadata == null ? readDataSourceMetadata() : metadata;
        DataSource result = client.setDataSourceMetadata(dataSourceId, effective);
        assertThat(result).as("Data source with metadata is nil").isNotNull();
        return result;
    }

    private static DataSourceSyncScheduleInput schedule(String cron) {
        var schedule = new DataSourceSyncScheduleInput();
        schedule.setGlobal(cron);
        schedule.setDataObjectSync(cron);
        schedule.setIdentitySync(cron);
        schedule.setAccessToTargetSync(cron);
        schedule.setAccessFromTargetSync(cron);
        schedule.setUsageSync(cron);
        return schedule;
    }

    private static boolean containsDataSourceById(java.util.stream.Stream<DataSource> stream, String id) {
        try (stream) {
            return stream.anyMatch(ds -> id.equals(ds.getId()));
        }
    }

    /**
     * Go {@code TestDataSources}: its subtests are sequential steps sharing the created data sources.
     * Go skips a step when an earlier step created nothing; here the earlier step throws instead.
     */
    @Test
    void testDataSources() throws IOException {
        // Subtest "Create a Data Source With Parent"
        DataSource parentDataSource = createDataSource(dataSourceClient, null);

        String name = "Test Data Source " + UUID.randomUUID();
        String description = name + " Description";
        var input = new DataSourceInput();
        input.setName(name);
        input.setDescription(description);
        input.setParent(parentDataSource.getId());
        input.setCanRequestAccess(true);
        input.setCanRequestAccessToTypes(List.of("table", "schema"));
        input.setSyncSchedule(schedule("0 0 * * *"));
        input.setCatalogSystemId(UUID.randomUUID());

        DataSource createdDataSource = createDataSource(dataSourceClient, input);
        assertThat(createdDataSource.getName()).isEqualTo(name);
        assertThat(createdDataSource.getDescription()).isEqualTo(description);
        assertThat(createdDataSource.getParent()).isNotNull();
        assertThat(createdDataSource.getParent().getId())
                .as("Parent for created Data Source does not match the original input")
                .isEqualTo(parentDataSource.getId());

        // Subtest "List Data Sources With Data Source List Filter"
        var parentFilter = new DataSourceFilterInput();
        parentFilter.setParent(parentDataSource.getId());
        assertThat(containsDataSourceById(
                        dataSourceClient.listDataSources(new DataSourceListOptions().filter(parentFilter)),
                        createdDataSource.getId()))
                .as("Created data source not found in the list")
                .isTrue();

        // Subtest "List Data Sources"
        assertThat(containsDataSourceById(dataSourceClient.listDataSources(), createdDataSource.getId()))
                .as("Created data source not found in the list")
                .isTrue();

        // Subtest "List Data Sources With Data Source List Search And With Data Source List Order".
        // A token unique to this run limits the search, and therefore the ordering assertion, to the
        // data sources created here. The names only differ in the first letter following the token,
        // so any collation orders them equally.
        String searchToken = "SortTest" + UUID.randomUUID().toString().replace("-", "");
        String namePrefix = "Test Data Source " + searchToken;
        List<String> names = List.of(namePrefix + "Alpha", namePrefix + "Bravo", namePrefix + "Charlie");
        var sortTestDataSources = new ArrayList<DataSource>();
        try {
            for (String sortName : names) {
                var sortInput = new DataSourceInput();
                sortInput.setName(sortName);
                sortInput.setDescription(sortName + " Description");
                sortTestDataSources.add(createDataSource(dataSourceClient, sortInput));
            }

            var listOptions = new DataSourceListOptions()
                    .search(searchToken)
                    .order(DataSourceOrderByInput.newBuilder().name(Sort.Desc).build());
            List<String> availableNames;
            try (var stream = dataSourceClient.listDataSources(listOptions)) {
                availableNames = stream.map(DataSource::getName).toList();
            }

            var expectedNames = new ArrayList<>(names);
            java.util.Collections.reverse(expectedNames);
            assertThat(availableNames)
                    .as("Data sources are not filtered by search and sorted in descending order")
                    .isEqualTo(expectedNames);
        } finally {
            // The Go subtest cleans these up when it ends.
            for (DataSource dataSource : sortTestDataSources) {
                dataSourceClient.deleteDataSource(dataSource.getId());
            }
        }

        // Subtest "Update Data Source"
        DataSource newParentDataSource = createDataSource(dataSourceClient, null);
        String newName = "Test Data Source " + UUID.randomUUID();
        String newDescription = newName + " Description";
        var update = new DataSourceInput();
        update.setName(newName);
        update.setDescription(newDescription);
        update.setParent(newParentDataSource.getId());
        update.setCanRequestAccess(false);
        update.setCanRequestAccessToTypes(List.of("schema"));
        update.setSyncSchedule(schedule("0 0 * * *"));
        update.setCatalogSystemId(UUID.randomUUID());

        DataSource updatedDataSource = dataSourceClient.updateDataSource(createdDataSource.getId(), update);
        assertThat(updatedDataSource.getName())
                .as("Data source name was not updated")
                .isEqualTo(newName);
        assertThat(updatedDataSource.getDescription())
                .as("Description was not updated")
                .isEqualTo(newDescription);
        assertThat(updatedDataSource.getParent().getId())
                .as("Parent was not updated")
                .isEqualTo(newParentDataSource.getId());
        createdDataSource = updatedDataSource;

        // Subtest "Get Data Source": the Go test requires the retrieved data source to equal the
        // updated one in full, which is compared here through its JSON tree.
        DataSource retrieved = dataSourceClient.getDataSource(createdDataSource.getId());
        assertThat(retrieved).as("Retrieved data source is nil").isNotNull();
        assertThat((Object) Json.MAPPER.valueToTree(retrieved)).isEqualTo(Json.MAPPER.valueToTree(createdDataSource));

        // First subtest "Get Masking Metadata": set the metadata
        DataSource withMetadata = setDataSourceMetadata(dataSourceClient, createdDataSource.getId(), metadata);
        assertThat(withMetadata.getId()).as("Data source ID should match").isEqualTo(createdDataSource.getId());

        // Second subtest "Get Masking Metadata"
        var maskingMetadata = dataSourceClient.getMaskingMetadata(createdDataSource.getId());
        assertThat(maskingMetadata).as("Retrieved masking metadata is nil").isNotNull();
        assertThat(maskingMetadata.getMaskTypes())
                .as("Mask types should not be empty")
                .isNotEmpty();
        assertThat(maskingMetadata.getDefaultMaskExternalName())
                .as("Default mask external name should match")
                .isEqualTo(metadata.getMaskingMetadata().getDefaultMaskExternalName());

        // Subtest "Get Usage Metadata"
        assertThat(dataSourceClient.getUsageMetadata(createdDataSource.getId()))
                .as("Retrieved usage metadata is nil")
                .isNotNull();

        // Subtest "Set Sync Configuration Parameter Values"
        var values = new ArrayList<SyncParameterValueInput>();
        values.add(new SyncParameterValueInput("global.sf-tags", true));
        values.add(new SyncParameterValueInput("global.sf-columns", true));
        values.add(new SyncParameterValueInput("global.page-size", 42));
        values.add(new SyncParameterValueInput("global.tag-name", "myTagValue"));
        DataSource withValues = dataSourceClient.setSyncConfigurationParameterValues(
                new SyncParameterValuesInput(createdDataSource.getId(), values));
        assertThat(withValues.getId()).isEqualTo(createdDataSource.getId());

        // Subtest "Trigger Data Source Agent Sync"
        var request = DataSourceSyncRequest.newBuilder()
                .dataSourceId(createdDataSource.getId())
                .dataObjectSync(true)
                .dataAccessFromTargetSync(false)
                .dataAccessToTargetSync(false)
                .identitySync(false)
                .dataUsageSync(false)
                .build();
        assertThat(dataSourceClient.triggerDataSourceAgentSync(request).getId()).isEqualTo(createdDataSource.getId());

        // Subtest "Delete Data Source with Parent", then verify it is gone
        String createdId = createdDataSource.getId();
        dataSourceClient.deleteDataSource(createdId);
        assertThatThrownBy(() -> dataSourceClient.getDataSource(createdId))
                .as("Expected error when getting deleted data source")
                .isInstanceOf(RuntimeException.class);

        // Subtest "Delete Parent Data Source after deletion of a child", then verify it is gone
        String parentId = parentDataSource.getId();
        dataSourceClient.deleteDataSource(parentId);
        assertThatThrownBy(() -> dataSourceClient.getDataSource(parentId))
                .as("Expected error when getting deleted data source")
                .isInstanceOf(RuntimeException.class);

        // Unlike Go, which leaves it behind, clean up the data source the child was moved to.
        dataSourceClient.deleteDataSource(newParentDataSource.getId());
    }

    @Test
    void getUnexistingDataSource() {
        assertThatThrownBy(() -> dataSourceClient.getDataSource("non-existent-id"))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("Data source not found");
    }

    @Test
    void deleteNonExistentDataSource() {
        assertThatThrownBy(() -> dataSourceClient.deleteDataSource("non-existent-id"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessageContaining("permission denied (data_source, delete) (non-existent-id)");
    }
}
