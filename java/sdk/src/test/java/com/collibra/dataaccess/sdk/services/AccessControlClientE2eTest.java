package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.types.AbacComparisonExpressionComparisonInput;
import com.collibra.dataaccess.sdk.types.AbacComparisonExpressionComparisonOperator;
import com.collibra.dataaccess.sdk.types.AbacComparisonExpressionInput;
import com.collibra.dataaccess.sdk.types.AbacComparisonExpressionLiteral;
import com.collibra.dataaccess.sdk.types.AbacComparisonExpressionOperandInput;
import com.collibra.dataaccess.sdk.types.AccessControl;
import com.collibra.dataaccess.sdk.types.AccessControlAction;
import com.collibra.dataaccess.sdk.types.AccessControlDataSourceInput;
import com.collibra.dataaccess.sdk.types.AccessControlFilterInput;
import com.collibra.dataaccess.sdk.types.AccessControlInput;
import com.collibra.dataaccess.sdk.types.AccessControlState;
import com.collibra.dataaccess.sdk.types.AccessControlWhatDoByNameInput;
import com.collibra.dataaccess.sdk.types.AccessControlWhatInputDO;
import com.collibra.dataaccess.sdk.types.AccessControlWhoOrderByInput;
import com.collibra.dataaccess.sdk.types.AccessWhatAccessControlItem;
import com.collibra.dataaccess.sdk.types.AccessWhatDataObjectItem;
import com.collibra.dataaccess.sdk.types.AccessWhatOrderByInput;
import com.collibra.dataaccess.sdk.types.AccessWhoItem;
import com.collibra.dataaccess.sdk.types.AccessWhoItemType;
import com.collibra.dataaccess.sdk.types.DataObject;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.GroupedDataAccessReturnItem;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.User;
import com.collibra.dataaccess.sdk.types.UserInput;
import com.collibra.dataaccess.sdk.types.UserType;
import com.collibra.dataaccess.sdk.types.WhatAbacRuleInput;
import com.collibra.dataaccess.sdk.types.WhoAbacRuleInput;
import com.collibra.dataaccess.sdk.types.WhoItemInput;

/**
 * End-to-end tests of {@link AccessControlClient}, ported from the Go {@code
 * AccessControlServiceTestSuite}. The suite fixtures (data source with metadata, imported data
 * objects and a test user) are created once in {@link #setUpSuite()} like Go's {@code SetupSuite}
 * and the data source is deleted again in {@link #tearDownSuite()}.
 */
@Tag("e2e")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AccessControlClientE2eTest {
    private CollibraClient sdkClient;
    private AccessControlClient accessControlClient;
    private DataSource createdDataSource;
    private User createdUser;

    /** Port of {@code SetupSuite}. */
    @BeforeAll
    void setUpSuite() throws IOException, InterruptedException {
        sdkClient = E2eSupport.createClient();
        accessControlClient = sdkClient.accessControl();
        // create data source
        DataSourceClient dataSourceClient = sdkClient.dataSource();
        assertThat(dataSourceClient).as("Failed to create Data Source client").isNotNull();

        DataSource dataSource = DataSourceClientE2eTest.createDataSource(dataSourceClient, null);
        createdDataSource = DataSourceClientE2eTest.setDataSourceMetadata(dataSourceClient, dataSource.getId(), null);
        // import data objects
        E2eImportHelper.importDataObjects(sdkClient, createdDataSource.getId());
        // create test user
        String userName = "Test User " + UUID.randomUUID();
        String userEmail = "test.user+" + UUID.randomUUID() + "@example.com";
        User user = sdkClient
                .user()
                .createUser(UserInput.newBuilder()
                        .name(userName)
                        .email(userEmail)
                        .type(UserType.Human)
                        .build());
        assertThat(user).as("Created user is nil").isNotNull();
        createdUser = user;
    }

    /** Port of {@code TearDownSuite}. */
    @AfterAll
    void tearDownSuite() {
        try {
            if (createdDataSource != null) {
                sdkClient.dataSource().deleteDataSource(createdDataSource.getId());
            }
        } finally {
            sdkClient.close();
        }
    }

    /** Port of {@code createTestAccessControl}. */
    private AccessControl createTestAccessControl(
            User user, String name, AccessControlAction action, String dataSourceId) {
        List<String> fullNames = List.of("RAITO_DBT.DEFAULT.CUSTOMER.FIRSTNAME", "RAITO_DBT.DEFAULT.CUSTOMER.LASTNAME");
        var whatDataObjects = AccessControlWhatInputDO.newBuilder()
                .permissions(List.of("SELECT"))
                .dataObjectByName(List.of(
                        AccessControlWhatDoByNameInput.newBuilder()
                                .dataSource(dataSourceId)
                                .fullName(fullNames.get(0))
                                .build(),
                        AccessControlWhatDoByNameInput.newBuilder()
                                .dataSource(dataSourceId)
                                .fullName(fullNames.get(1))
                                .build()))
                .build();
        return accessControlClient.createAccessControl(AccessControlInput.newBuilder()
                .name(name)
                .action(action)
                .dataSources(List.of(AccessControlDataSourceInput.newBuilder()
                        .dataSource(dataSourceId)
                        .build()))
                .whoItems(List.of(WhoItemInput.newBuilder().user(user.getId()).build()))
                .whatDataObjects(List.of(whatDataObjects))
                .build());
    }

    private static <T> Iterable<T> iterable(Stream<T> stream) {
        return stream::iterator;
    }

    private static AbacComparisonExpressionInput comparison(
            AbacComparisonExpressionComparisonOperator operator, String leftOperand, String literal) {
        return AbacComparisonExpressionInput.newBuilder()
                .comparison(AbacComparisonExpressionComparisonInput.newBuilder()
                        .operator(operator)
                        .leftOperand(leftOperand)
                        .rightOperand(AbacComparisonExpressionOperandInput.newBuilder()
                                .literal(AbacComparisonExpressionLiteral.newBuilder()
                                        .string(literal)
                                        .build())
                                .build())
                        .build())
                .build();
    }

    private static WhoAbacRuleInput emailWhoAbacRule(String id) {
        return WhoAbacRuleInput.newBuilder()
                .id(id)
                .type(AccessWhoItemType.WhoGrant)
                .rule(comparison(AbacComparisonExpressionComparisonOperator.PropertyContains, "email", "example.com"))
                .build();
    }

    private static WhatAbacRuleInput stripeWhatAbacRule(String id, String scopeId) {
        return WhatAbacRuleInput.newBuilder()
                .id(id)
                .doTypes(List.of("schema"))
                .permissions(List.of("READ"))
                .scope(List.of(scopeId))
                .rule(comparison(AbacComparisonExpressionComparisonOperator.HasTag, "source_system", "Stripe"))
                .build();
    }

    /** Port of {@code TestAccessControls}; the Go subtests share state, so they are ordered steps. */
    @Test
    void testAccessControls() {
        AccessControl createdAccessControl;

        // Subtest "Create Access Control"
        {
            String name = "Test Access Control " + UUID.randomUUID();
            AccessControlAction action = AccessControlAction.Grant;
            AccessControl accessControl = createTestAccessControl(createdUser, name, action, createdDataSource.getId());
            assertThat(accessControl).isNotNull();
            assertThat(accessControl.getName()).isEqualTo(name);
            assertThat(accessControl.getAction()).isEqualTo(action);
            assertThat(accessControl.getSyncData().get(0).getDataSource().getId())
                    .isEqualTo(createdDataSource.getId());
            // store created access control for further tests
            createdAccessControl = accessControl;
        }

        // Subtest "List Access Controls With Filter By Data Source"
        {
            Assumptions.assumeTrue(createdAccessControl != null, "Skipping test because createdAccessControl is nil");

            var filter = new AccessControlFilterInput();
            filter.setDataSource(createdDataSource.getId());
            boolean found = false;

            try (var response = accessControlClient.listAccessControls(
                    AccessControlListOptions.builder().filter(filter).build())) {
                for (AccessControl accessControl : iterable(response)) {
                    if (accessControl.getId().equals(createdAccessControl.getId())) {
                        assertThat(accessControl.getName()).isEqualTo(createdAccessControl.getName());
                        assertThat(accessControl.getAction()).isEqualTo(createdAccessControl.getAction());

                        found = true;
                        break;
                    }
                }
            }

            assertThat(found).as("Created access control not found in list").isTrue();
        }

        // Subtest "Update Access Control"
        {
            Assumptions.assumeTrue(createdAccessControl != null, "Skipping test because createdAccessControl is nil");

            String newName = "Updated Access Control Name " + UUID.randomUUID();
            AccessControl updatedAccessControl = accessControlClient.updateAccessControl(
                    createdAccessControl.getId(),
                    AccessControlInput.newBuilder().name(newName).build());
            assertThat(updatedAccessControl).as("Updated access control is nil").isNotNull();
            assertThat(updatedAccessControl.getName())
                    .as("Access control name was not updated")
                    .isEqualTo(newName);
            createdAccessControl = updatedAccessControl;
        }

        // Subtest "Deactivate Access Control"
        {
            Assumptions.assumeTrue(createdAccessControl != null, "Skipping test because createdAccessControl is nil");
            // deactivate access control. Test assumes that created access control is active
            accessControlClient.deactivateAccessControl(createdAccessControl.getId());
            // get and verify deactivation
            AccessControl deactivatedAccessControl = accessControlClient.getAccessControl(createdAccessControl.getId());
            assertThat(deactivatedAccessControl)
                    .as("Deactivated access control is nil")
                    .isNotNull();
            assertThat(deactivatedAccessControl.getState())
                    .as("Access control was not deactivated")
                    .isEqualTo(AccessControlState.Inactive);
            createdAccessControl = deactivatedAccessControl;
        }

        // Subtest "Activate Access Control"
        {
            Assumptions.assumeTrue(createdAccessControl != null, "Skipping test because createdAccessControl is nil");
            // activate access control back
            accessControlClient.activateAccessControl(createdAccessControl.getId());
            // get and verify activation
            AccessControl activatedAccessControl = accessControlClient.getAccessControl(createdAccessControl.getId());
            assertThat(activatedAccessControl)
                    .as("Activated access control is nil")
                    .isNotNull();
            assertThat(activatedAccessControl.getState())
                    .as("Access control was not activated")
                    .isEqualTo(AccessControlState.Active);
            createdAccessControl = activatedAccessControl;
        }

        // Subtest "Delete Access Control"
        {
            Assumptions.assumeTrue(createdAccessControl != null, "Skipping test because createdAccessControl is nil");

            accessControlClient.deleteAccessControl(createdAccessControl.getId());

            // get the deleted access control: no error, but a Deleted state
            AccessControl deletedAccessControl = accessControlClient.getAccessControl(createdAccessControl.getId());
            assertThat(deletedAccessControl.getState())
                    .as("Deleted access control should have a 'Deleted' state")
                    .isEqualTo(AccessControlState.Deleted);
        }
    }

    /** Port of {@code TestDeleteUnexistentAccessControl}. */
    @Test
    void testDeleteUnexistentAccessControl() {
        String nonExistentAccessControlId = UUID.randomUUID().toString();

        assertThatThrownBy(() -> accessControlClient.deleteAccessControl(nonExistentAccessControlId))
                .as("Expected error when deleting non-existent access control")
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("not found");
    }

    /** Port of {@code TestAccessControlsGetWhoList}. */
    @Test
    void testAccessControlsGetWhoList() {
        String name = "Test Access Control " + UUID.randomUUID();
        AccessControl createdAccessControl =
                createTestAccessControl(createdUser, name, AccessControlAction.Grant, createdDataSource.getId());

        // Subtest "Get Access Control Who List"
        {
            Assumptions.assumeTrue(
                    createdAccessControl != null && createdUser != null,
                    "Skipping test because createdAccessControl or createdUser is nil");

            boolean found = false;
            try (var response = accessControlClient.getAccessControlWhoList(createdAccessControl.getId())) {
                for (AccessWhoItem who : iterable(response)) {
                    // Only users carry an email to compare
                    if (who.getItem() instanceof User user) {
                        String email = user.getEmail();
                        String expectedEmail = createdUser.getEmail();
                        if (email != null && expectedEmail != null && email.equals(expectedEmail)) {
                            found = true;
                            break;
                        }
                    }
                }
            }

            assertThat(found)
                    .as("Expected user %s not found in access control who list", createdUser.getEmail())
                    .isTrue();
        }

        // Subtest "Get Access Control Who List With Asc Sort Order"
        {
            Assumptions.assumeTrue(
                    createdAccessControl != null && createdUser != null,
                    "Skipping test because createdAccessControl or createdUser is nil");

            var order = new AccessControlWhoOrderByInput();
            order.setName(Sort.Asc);
            List<String> availableNames = new ArrayList<>();

            try (var response = accessControlClient.getAccessControlWhoList(
                    createdAccessControl.getId(),
                    AccessControlWhoListOptions.builder().order(order).build())) {
                for (AccessWhoItem who : iterable(response)) {
                    if (who.getItem() instanceof User user) {
                        availableNames.add(user.getName());
                    }
                }
            }

            assertThat(availableNames)
                    .as("Access control who names are not sorted in ascending order")
                    .isSorted();
        }
    }

    /** Port of {@code TestAccessControlsGetWhatDataObjectList}. */
    @Test
    void testAccessControlsGetWhatDataObjectList() {
        String name = "Test Access Control " + UUID.randomUUID();
        AccessControl createdAccessControl =
                createTestAccessControl(createdUser, name, AccessControlAction.Grant, createdDataSource.getId());

        // Subtest "Get Access Control What Data Object List"
        {
            Assumptions.assumeTrue(createdAccessControl != null, "Skipping test because createdAccessControl is nil");

            boolean found = false;
            try (var response = accessControlClient.getAccessControlWhatDataObjectList(createdAccessControl.getId())) {
                for (AccessWhatDataObjectItem what : iterable(response)) {
                    if ("RAITO_DBT.DEFAULT.CUSTOMER.LASTNAME"
                            .equals(what.getDataObject().getFullName())) {
                        found = true;
                        break;
                    }
                }
            }

            assertThat(found)
                    .as("Expected data object RAITO_DBT.DEFAULT.CUSTOMER.LASTNAME not found in access control"
                            + " what list")
                    .isTrue();
        }

        // Subtest "Get Access Control What Data Object List With Desc Sort Order"
        {
            Assumptions.assumeTrue(createdAccessControl != null, "Skipping test because createdAccessControl is nil");

            var order = new AccessWhatOrderByInput();
            order.setName(Sort.Desc);

            List<String> availableItems = new ArrayList<>();
            try (var response = accessControlClient.getAccessControlWhatDataObjectList(
                    createdAccessControl.getId(),
                    AccessControlWhatListOptions.builder().order(order).build())) {
                for (AccessWhatDataObjectItem what : iterable(response)) {
                    availableItems.add(what.getDataObject().getFullName());
                }
            }

            assertThat(availableItems.size())
                    .as("Not enough items to verify descending order")
                    .isGreaterThan(1);
            assertThat(availableItems)
                    .as("Data source names are not sorted in descending order")
                    .isSortedAccordingTo(Collections.reverseOrder());
        }
    }

    /** Port of {@code TestAccessControlsGetWhatAccessControlList}. */
    @Test
    void testAccessControlsGetWhatAccessControlList() {
        String name = "Test Access Control " + UUID.randomUUID();
        AccessControl createdAccessControl =
                createTestAccessControl(createdUser, name, AccessControlAction.Grant, createdDataSource.getId());

        // Subtest "Get Access Control What Access Control List"
        {
            Assumptions.assumeTrue(createdAccessControl != null, "Skipping test because createdAccessControl is nil");
            // create another access control that references the first one in WhatAccessControlList
            String otherName = "Test Access Control for WhatAccessControlList " + UUID.randomUUID();
            String dataSource = createdDataSource.getId();
            var whatDataObjects = AccessControlWhatInputDO.newBuilder()
                    .dataObjectByName(List.of(AccessControlWhatDoByNameInput.newBuilder()
                            .dataSource(dataSource)
                            .fullName("RAITO_DBT.DEFAULT.CUSTOMER")
                            .build()))
                    .build();

            AccessControl accessControlThanRefersExistingOne =
                    accessControlClient.createAccessControl(AccessControlInput.newBuilder()
                            .name(otherName)
                            .action(AccessControlAction.Grant)
                            .dataSources(List.of(AccessControlDataSourceInput.newBuilder()
                                    .dataSource(dataSource)
                                    .build()))
                            .whoItems(List.of(WhoItemInput.newBuilder()
                                    .accessControl(createdAccessControl.getId())
                                    .build()))
                            .whatDataObjects(List.of(whatDataObjects))
                            .build());
            assertThat(accessControlThanRefersExistingOne)
                    .as("Created access control is nil")
                    .isNotNull();

            boolean found = false;
            try (var response =
                    accessControlClient.getAccessControlWhatAccessControlList(createdAccessControl.getId())) {
                for (AccessWhatAccessControlItem item : iterable(response)) {
                    if (item.getAccessControl().getId().equals(accessControlThanRefersExistingOne.getId())) {
                        found = true;
                        break;
                    }
                }
            }

            assertThat(found)
                    .as("Expected access control not found in what access control list")
                    .isTrue();
        }
    }

    /** Port of {@code TestCreateAccessControlWithWhoAbacRules}. */
    @Test
    void testCreateAccessControlWithWhoAbacRules() {
        Assumptions.assumeTrue(createdUser != null, "Skipping test because createdUser is nil");

        String name = "Test Access Control with WHO ABAC " + UUID.randomUUID();
        String dataSource = createdDataSource.getId();

        AccessControl accessControl = accessControlClient.createAccessControl(AccessControlInput.newBuilder()
                .name(name)
                .action(AccessControlAction.Grant)
                .dataSources(List.of(AccessControlDataSourceInput.newBuilder()
                        .dataSource(dataSource)
                        .build()))
                .whatDataObjects(List.of(AccessControlWhatInputDO.newBuilder()
                        .dataObjectByName(List.of(AccessControlWhatDoByNameInput.newBuilder()
                                .dataSource(dataSource)
                                .fullName("RAITO_DBT.DEFAULT.CUSTOMER")
                                .build()))
                        .build()))
                .whoAbacRules(List.of(emailWhoAbacRule("who-rule1")))
                .build());
        assertThat(accessControl).as("Created access control is nil").isNotNull();
        assertThat(accessControl.getWhoAbacRules())
                .as("Expected 1 WHO ABAC rule")
                .hasSize(1);
        assertThat(accessControl.getWhoAbacRules().get(0).getId())
                .as("WHO ABAC rule ID mismatch")
                .isEqualTo("who-rule1");
        assertThat(accessControl.getWhoAbacRules().get(0).getType())
                .as("WHO ABAC rule type mismatch")
                .isEqualTo(AccessWhoItemType.WhoGrant);
    }

    /** Port of {@code TestUpdateAccessControlAbacRules}. */
    @Test
    void testUpdateAccessControlAbacRules() {
        String name = "Test Access Control for ABAC Update " + UUID.randomUUID();
        AccessControl createdAccessControl =
                createTestAccessControl(createdUser, name, AccessControlAction.Grant, createdDataSource.getId());
        assertThat(createdAccessControl).isNotNull();
        assertThat(createdAccessControl.getWhatAbacRules())
                .as("Expected no WHAT ABAC rules on initial creation")
                .isNullOrEmpty();
        assertThat(createdAccessControl.getWhoAbacRules())
                .as("Expected no WHO ABAC rules on initial creation")
                .isNullOrEmpty();

        String raitoDbtId = sdkClient.dataObject().getDataObjectIdByName("RAITO_DBT", createdDataSource.getId());

        AccessControl updatedAccessControl = accessControlClient.updateAccessControl(
                createdAccessControl.getId(),
                AccessControlInput.newBuilder()
                        .whatAbacRules(List.of(stripeWhatAbacRule("what-rule1", raitoDbtId)))
                        .whoAbacRules(List.of(emailWhoAbacRule("who-rule1")))
                        .build());
        assertThat(updatedAccessControl).as("Updated access control is nil").isNotNull();

        assertThat(updatedAccessControl.getWhatAbacRules())
                .as("Expected 1 WHAT ABAC rule after update")
                .hasSize(1);
        assertThat(updatedAccessControl.getWhatAbacRules().get(0).getId())
                .as("WHAT ABAC rule ID mismatch")
                .isEqualTo("what-rule1");
        assertThat(updatedAccessControl.getWhatAbacRules().get(0).getDoTypes())
                .as("WHAT ABAC rule doTypes mismatch")
                .isEqualTo(List.of("schema"));

        assertThat(updatedAccessControl.getWhoAbacRules())
                .as("Expected 1 WHO ABAC rule after update")
                .hasSize(1);
        assertThat(updatedAccessControl.getWhoAbacRules().get(0).getId())
                .as("WHO ABAC rule ID mismatch")
                .isEqualTo("who-rule1");
        assertThat(updatedAccessControl.getWhoAbacRules().get(0).getType())
                .as("WHO ABAC rule type mismatch")
                .isEqualTo(AccessWhoItemType.WhoGrant);
    }

    /** Port of {@code TestGetAccessControlABACWhatScope}. */
    @Test
    void testGetAccessControlAbacWhatScope() {
        Assumptions.assumeTrue(createdUser != null, "Skipping test because createdUser is nil");

        // RAITO_DBT (database) contains RAITO_DBT.DEFAULT (schema) which has tag source_system=Stripe
        String raitoDbtId = sdkClient.dataObject().getDataObjectIdByName("RAITO_DBT", createdDataSource.getId());

        String name = "Test Access Control for WhatAccessControlList " + UUID.randomUUID();
        String dataSource = createdDataSource.getId();

        AccessControl accessControl = accessControlClient.createAccessControl(AccessControlInput.newBuilder()
                .name(name)
                .action(AccessControlAction.Grant)
                .dataSources(List.of(AccessControlDataSourceInput.newBuilder()
                        .dataSource(dataSource)
                        .build()))
                .whoItems(List.of(
                        WhoItemInput.newBuilder().user(createdUser.getId()).build()))
                .whatAbacRules(List.of(stripeWhatAbacRule("rule1", raitoDbtId)))
                .build());
        assertThat(accessControl).as("Created access control is nil").isNotNull();

        boolean found = false;
        try (var response = accessControlClient.getAccessControlAbacWhatScope(accessControl.getId(), "rule1")) {
            for (DataObject item : iterable(response)) {
                if (item != null) {
                    found = true;
                    break;
                }
            }
        }

        assertThat(found)
                .as("Expected ABAC what scope not found in access control")
                .isTrue();
    }

    /** Port of {@code TestDataObjectAccessList}. */
    @Test
    void testDataObjectAccessList() {
        var dataObjectClient = sdkClient.dataObject();
        assertThat(createdUser).as("createdUser must be set up by the suite").isNotNull();

        // distinctAccess only surfaces a user when the granted permission intersects the queried
        // data object type's applicable permissions. Columns have no applicable permissions, so a
        // column's access list is always empty. Grant SELECT (a table permission) on the CUSTOMER
        // table and query the table itself.
        String name = "Test Access Control " + UUID.randomUUID();
        String tableFullName = "RAITO_DBT.DEFAULT.CUSTOMER";
        AccessControl createdAccessControl = accessControlClient.createAccessControl(AccessControlInput.newBuilder()
                .name(name)
                .action(AccessControlAction.Grant)
                .dataSources(List.of(AccessControlDataSourceInput.newBuilder()
                        .dataSource(createdDataSource.getId())
                        .build()))
                .whoItems(List.of(
                        WhoItemInput.newBuilder().user(createdUser.getId()).build()))
                .whatDataObjects(List.of(AccessControlWhatInputDO.newBuilder()
                        .permissions(List.of("SELECT"))
                        .dataObjectByName(List.of(AccessControlWhatDoByNameInput.newBuilder()
                                .dataSource(createdDataSource.getId())
                                .fullName(tableFullName)
                                .build()))
                        .build()))
                .build());
        assertThat(createdAccessControl).isNotNull();

        String tableId = dataObjectClient.getDataObjectIdByName(tableFullName, createdDataSource.getId());

        // Subtest "GetDataObjectAccessList returns the granted user and AC"
        {
            boolean foundUser = false;
            boolean foundAc = false;

            try (var response = dataObjectClient.getDataObjectAccessList(tableId)) {
                for (GroupedDataAccessReturnItem item : iterable(response)) {
                    assertThat(item).as("Access item should not be nil").isNotNull();

                    if (!item.getUser().getId().equals(createdUser.getId())) {
                        continue;
                    }

                    foundUser = true;

                    for (AccessControl ac : item.getNearestAccessControls()) {
                        if (ac != null && ac.getId().equals(createdAccessControl.getId())) {
                            foundAc = true;
                            break;
                        }
                    }
                }
            }

            assertThat(foundUser)
                    .as("Expected created user %s in access list of CUSTOMER data object", createdUser.getId())
                    .isTrue();
            assertThat(foundAc)
                    .as(
                            "Expected created AC %s among NearestAccessControls for user %s",
                            createdAccessControl.getId(), createdUser.getId())
                    .isTrue();
        }

        // Subtest "GetUserAccessToDataObject finds granted user"
        {
            GroupedDataAccessReturnItem item = dataObjectClient.getUserAccessToDataObject(tableId, createdUser.getId());
            assertThat(item)
                    .as("Expected non-nil access entry for granted user")
                    .isNotNull();
            assertThat(item.getUser().getId()).isEqualTo(createdUser.getId());

            List<String> acIds = new ArrayList<>();
            for (AccessControl ac : item.getNearestAccessControls()) {
                if (ac != null) {
                    acIds.add(ac.getId());
                }
            }

            assertThat(acIds).as("Expected created AC in NearestAccessControls").contains(createdAccessControl.getId());
        }

        // Subtest "GetUserAccessToDataObject returns nil for unrelated user id"
        {
            GroupedDataAccessReturnItem item =
                    dataObjectClient.getUserAccessToDataObject(tableId, "nonexistent-user-id-" + UUID.randomUUID());
            assertThat(item).as("Expected nil for user with no access").isNull();
        }
    }
}
