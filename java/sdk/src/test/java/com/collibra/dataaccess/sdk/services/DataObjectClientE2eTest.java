package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.exception.DataAccessException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.types.DataObject;
import com.collibra.dataaccess.sdk.types.DataObjectFilterInput;
import com.collibra.dataaccess.sdk.types.DataObjectOrderByInput;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.Sort;

/**
 * End-to-end tests of {@link DataObjectClient}, ported from the Go data object test suite. The
 * suite imports the data objects in {@code testdata/test_data_objects.json} into a fresh data
 * source before the tests run.
 */
@Tag("e2e")
class DataObjectClientE2eTest {
    private static CollibraClient sdkClient;
    private static DataSource createdDataSource;
    private static DataObjectClient dataObjectClient;

    @BeforeAll
    static void setUp() throws IOException, InterruptedException {
        sdkClient = E2eSupport.createClient();

        DataSourceClient dataSourceClient = sdkClient.dataSource();
        DataSource dataSource = DataSourceClientE2eTest.createDataSource(dataSourceClient, null);
        createdDataSource = DataSourceClientE2eTest.setDataSourceMetadata(dataSourceClient, dataSource.getId(), null);

        E2eImportHelper.importDataObjects(sdkClient, createdDataSource.getId());

        dataObjectClient = sdkClient.dataObject();
        assertThat(dataObjectClient).as("Failed to create Data Object client").isNotNull();
    }

    @AfterAll
    static void tearDown() {
        try {
            sdkClient.dataSource().deleteDataSource(createdDataSource.getId());
        } finally {
            sdkClient.close();
        }
    }

    /** Go {@code TestDataObjects}; its three subtests are steps. */
    @Test
    void dataObjects() {
        // Subtest: List Data Objects Without Filters
        List<String> availableDataObjects;
        try (var stream = dataObjectClient.listDataObjects()) {
            availableDataObjects = stream.map(DataObject::getFullName).toList();
        }
        // Verify that at least 5 data objects imported in setup are present
        assertThat(availableDataObjects.size())
                .as("Listed data objects count is less than expected")
                .isGreaterThanOrEqualTo(5);

        // Subtest: List Data Objects With Data Source Filter and Asc Order
        List<String> expectedFullNames = List.of(
                "RAITO_DBT",
                "RAITO_DBT.DEFAULT",
                "RAITO_DBT.DEFAULT.CUSTOMER",
                "RAITO_DBT.DEFAULT.CUSTOMER.LASTNAME",
                "RAITO_DBT.DEFAULT.CUSTOMER.FIRSTNAME");
        var options = new DataObjectListOptions()
                .filter(DataObjectFilterInput.newBuilder()
                        .dataSources(List.of(createdDataSource.getId()))
                        .build())
                .order(DataObjectOrderByInput.newBuilder().fullName(Sort.Asc).build());
        List<String> fullNamesList;
        try (var stream = dataObjectClient.listDataObjects(options)) {
            fullNamesList = new ArrayList<>(stream.map(DataObject::getFullName).toList());
        }
        assertThat(fullNamesList)
                .as("Number of data objects does not match expected")
                .hasSameSizeAs(expectedFullNames);
        assertThat(fullNamesList).containsAll(expectedFullNames);
        // Verify ascending order
        assertThat(fullNamesList)
                .as("Names should be sorted in ascending order")
                .isSortedAccordingTo(Comparator.naturalOrder());

        // Subtest: Get Data Object By Name Then By Id And Compare Details
        String dataObjectName = "RAITO_DBT.DEFAULT";
        String dataObjectId = dataObjectClient.getDataObjectIdByName(
                dataObjectName, createdDataSource.getId(), new DataObjectByExternalIdOptions().includeDataSource());
        assertThat(dataObjectId).as("Data object should not be nil").isNotNull();
        DataObject details = dataObjectClient.getDataObject(dataObjectId);
        assertThat(details).as("Data object details should not be nil").isNotNull();
        assertThat(details.getFullName()).as("Data object name should match").isEqualTo(dataObjectName);
        assertThat(details.getDataSource().getId())
                .as("Data source ID should match")
                .isEqualTo(createdDataSource.getId());
    }

    /** Go {@code TestGetDataObjectAccessListNotFound}. */
    @Test
    void getDataObjectAccessListNotFound() {
        assertThatThrownBy(() -> dataObjectClient
                        .getDataObjectAccessList("non-existent-id")
                        .toList())
                .isInstanceOf(NotFoundException.class);
    }

    /** Go {@code TestGetDataObjectIdByNameErrors}; its two subtests are steps. */
    @Test
    void getDataObjectIdByNameErrors() {
        // Subtest: non-existent fullname returns not-found error
        assertThatThrownBy(() -> dataObjectClient.getDataObjectIdByName("NON.EXISTENT.NAME", createdDataSource.getId()))
                .isInstanceOf(DataAccessException.class)
                .hasMessageContaining("expected 1 data object but got 0");

        // Subtest: non-existent data source ID returns ErrNotFound
        assertThatThrownBy(
                        () -> dataObjectClient.getDataObjectIdByName("RAITO_DBT.DEFAULT.CUSTOMER", "non-existent-id"))
                .isInstanceOf(NotFoundException.class);
    }
}
