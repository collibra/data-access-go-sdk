package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.types.AccessRequestDataObjectWhatInput;
import com.collibra.dataaccess.sdk.types.AccessRequestInput;
import com.collibra.dataaccess.sdk.types.AccessRequestWhatInput;
import com.collibra.dataaccess.sdk.types.AccessRequestWhoInput;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.User;
import com.collibra.dataaccess.sdk.types.UserInput;
import com.collibra.dataaccess.sdk.types.UserType;

/**
 * End-to-end test of {@link AccessRequestClient}, ported from the Go access request test suite. The
 * suite creates a data source with imported data objects and a user, and deletes the data source
 * again afterwards.
 */
@Tag("e2e")
class AccessRequestClientE2eTest {
    private static CollibraClient sdkClient;
    private static AccessRequestClient accessRequestClient;
    private static DataSource createdDataSource;
    private static User createdUser;
    private static String dataObjectId;

    @BeforeAll
    static void setUp() throws IOException, InterruptedException {
        sdkClient = E2eSupport.createClient();

        accessRequestClient = sdkClient.accessRequest();
        assertThat(accessRequestClient)
                .as("Failed to create AccessRequest client")
                .isNotNull();

        DataSourceClient dataSourceClient = sdkClient.dataSource();
        DataSource dataSource = DataSourceClientE2eTest.createDataSource(dataSourceClient, null);
        createdDataSource = DataSourceClientE2eTest.setDataSourceMetadata(dataSourceClient, dataSource.getId(), null);

        E2eImportHelper.importDataObjects(sdkClient, createdDataSource.getId());

        dataObjectId =
                sdkClient.dataObject().getDataObjectIdByName("RAITO_DBT.DEFAULT.CUSTOMER", createdDataSource.getId());

        createdUser = sdkClient
                .user()
                .createUser(UserInput.newBuilder()
                        .name("Test User " + UUID.randomUUID())
                        .email("test.user+" + UUID.randomUUID() + "@example.com")
                        .type(UserType.Human)
                        .build());
        assertThat(createdUser).as("Created user is nil").isNotNull();
    }

    @AfterAll
    static void tearDown() {
        try {
            sdkClient.dataSource().deleteDataSource(createdDataSource.getId());
        } finally {
            sdkClient.close();
        }
    }

    /** Go {@code TestCreateAccessRequest}. */
    @Test
    void createAccessRequest() {
        String name = "Test Access Request " + UUID.randomUUID();
        String description = "Test Access Request Description";
        AccessRequestInput input = AccessRequestInput.newBuilder()
                .name(name)
                .description(description)
                .who(AccessRequestWhoInput.newBuilder()
                        .users(List.of(createdUser.getId()))
                        .build())
                .what(List.of(AccessRequestWhatInput.newBuilder()
                        .dataObject(AccessRequestDataObjectWhatInput.newBuilder()
                                .id(dataObjectId)
                                .permissions(List.of("SELECT"))
                                .build())
                        .build()))
                .build();

        var accessRequest = accessRequestClient.createAccessRequest(input);
        assertThat(accessRequest).as("Created AccessRequest is nil").isNotNull();
        assertThat(accessRequest.getId()).as("AccessRequest id is empty").isNotEmpty();
        assertThat(accessRequest.getName()).as("AccessRequest name is nil").isNotNull();
        assertThat(accessRequest.getName()).isEqualTo(name);
        assertThat(accessRequest.getDescription()).isEqualTo(description);
    }
}
