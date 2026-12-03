package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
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
import com.collibra.dataaccess.sdk.types.RoleAssignment;
import com.collibra.dataaccess.sdk.types.RoleAssignmentFilterInput;
import com.collibra.dataaccess.sdk.types.RoleAssignmentOrderInput;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.User;
import com.collibra.dataaccess.sdk.types.WhoItemInput;

/**
 * End-to-end tests of the role client, ported from the Go {@code RoleServiceTestSuite}.
 *
 * <p>Like the Go suite, the set-up creates a data source with metadata, imports the data objects of
 * {@code testdata/test_data_objects.json} and creates an access control, all through the SDK, and
 * the tear-down deletes the data source.
 */
@Tag("e2e")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RoleClientE2eTest {
    private static final String CUSTOMER = "RAITO_DBT.DEFAULT.CUSTOMER";

    private CollibraClient sdkClient;
    private RoleClient roleClient;
    private DataSource createdDataSource;
    private AccessControl createdAccessControl;
    private String roleId;
    // ID of the current (admin) user, guaranteed to be a valid assignee.
    private String assigneeUserId;

    @BeforeAll
    void setUp() throws IOException, InterruptedException {
        sdkClient = E2eSupport.createClient();
        roleClient = sdkClient.role();

        DataSourceClient dataSourceClient = sdkClient.dataSource();
        DataSource dataSource = DataSourceClientE2eTest.createDataSource(dataSourceClient, null);
        createdDataSource = DataSourceClientE2eTest.setDataSourceMetadata(dataSourceClient, dataSource.getId(), null);
        E2eImportHelper.importDataObjects(sdkClient, createdDataSource.getId());

        // Use the current (admin) user as the assignee: newly-created users are not recognised as
        // valid role assignees until they are synced.
        User currentUser = sdkClient.user().getCurrentUser();
        assertThat(currentUser).as("Failed to get current user").isNotNull();
        assigneeUserId = currentUser.getId();

        String dataSourceId = createdDataSource.getId();
        try {
            createdAccessControl = sdkClient
                    .accessControl()
                    .createAccessControl(AccessControlInput.newBuilder()
                            .name("Test AC for Roles " + UUID.randomUUID())
                            .action(AccessControlAction.Grant)
                            .dataSources(List.of(AccessControlDataSourceInput.newBuilder()
                                    .dataSource(dataSourceId)
                                    .build()))
                            .whoItems(List.of(WhoItemInput.newBuilder()
                                    .user(assigneeUserId)
                                    .build()))
                            .whatDataObjects(List.of(AccessControlWhatInputDO.newBuilder()
                                    .dataObjectByName(List.of(AccessControlWhatDoByNameInput.newBuilder()
                                            .dataSource(dataSourceId)
                                            .fullName(CUSTOMER)
                                            .build()))
                                    .build()))
                            .build());
        } catch (RuntimeException e) {
            System.err.println("Warning: could not create test access control (skipping AC-related tests): " + e);
        }

        // Discover an existing role ID from global role assignments.
        try (var assignments = roleClient.listRoleAssignments()) {
            roleId = assignments.findFirst().map(ra -> ra.getRole().getId()).orElse(null);
        }
        assertThat(roleId)
                .as("No role assignments found in the system; cannot run role tests")
                .isNotEmpty();
    }

    @AfterAll
    void tearDown() {
        try {
            sdkClient.dataSource().deleteDataSource(createdDataSource.getId());
        } finally {
            sdkClient.close();
        }
    }

    private static boolean assignedTo(RoleAssignment ra, String userId) {
        return ra.getTo() instanceof User u && u.getId().equals(userId);
    }

    @Test
    void getRole() {
        var role = roleClient.getRole(roleId);

        assertThat(role).isNotNull();
        assertThat(role.getId()).isEqualTo(roleId);
        assertThat(role.getName()).isNotEmpty();
    }

    @Test
    void listRoleAssignments() {
        // List All Role Assignments
        assertThat(roleClient.listRoleAssignments().findFirst()).isPresent();

        // List Role Assignments Filtered By Role
        var filter = new RoleAssignmentFilterInput();
        filter.setRole(roleId);
        roleClient
                .listRoleAssignments(RoleAssignmentListOptions.create().filter(filter))
                .forEach(ra -> assertThat(ra.getRole().getId()).isEqualTo(roleId));

        // List Role Assignments Ordered By UserName Asc
        var order = new RoleAssignmentOrderInput();
        order.setUserName(Sort.Asc);
        List<String> names = new ArrayList<>();
        roleClient
                .listRoleAssignments(RoleAssignmentListOptions.create().order(order))
                .forEach(ra -> {
                    if (ra.getTo() instanceof User u) {
                        names.add(u.getId());
                    }
                });
        assertThat(names).as("Expected at least one user-to-role assignment").isNotEmpty();
    }

    @Test
    void updateAndListRoleAssigneesOnDataSource() {
        String dataSourceId = createdDataSource.getId();

        // Update Role Assignees On Data Source
        var role = roleClient.updateRoleAssigneesOnDataSource(dataSourceId, roleId, assigneeUserId);
        assertThat(role).isNotNull();
        assertThat(role.getId()).isEqualTo(roleId);

        // List Role Assignments On Data Source
        assertThat(roleClient.listRoleAssignmentsOnDataSource(dataSourceId))
                .as("Test user not found in role assignments on data source")
                .anyMatch(ra -> assignedTo(ra, assigneeUserId));

        // List Role Assignments On Data Source Filtered By User
        var filter = new RoleAssignmentFilterInput();
        filter.setUser(assigneeUserId);
        assertThat(roleClient.listRoleAssignmentsOnDataSource(
                        dataSourceId, RoleAssignmentListOptions.create().filter(filter)))
                .as("Test user not found when filtering role assignments on data source by user")
                .anyMatch(ra -> assignedTo(ra, assigneeUserId));
    }

    @Test
    void updateAndListRoleAssigneesOnDataObject() {
        String dataObjectId = sdkClient.dataObject().getDataObjectIdByName(CUSTOMER, createdDataSource.getId());
        assertThat(dataObjectId).as("Failed to get data object ID").isNotEmpty();

        // Update Role Assignees On Data Object
        var role = roleClient.updateRoleAssigneesOnDataObject(dataObjectId, roleId, assigneeUserId);
        assertThat(role).isNotNull();
        assertThat(role.getId()).isEqualTo(roleId);

        // List Role Assignments On Data Object
        assertThat(roleClient.listRoleAssignmentsOnDataObject(dataObjectId))
                .as("Test user not found in role assignments on data object")
                .anyMatch(ra -> assignedTo(ra, assigneeUserId));

        // List Role Assignments On Data Object Ordered By RoleName Desc
        var order = new RoleAssignmentOrderInput();
        order.setRoleName(Sort.Desc);
        List<String> roleNames = roleClient
                .listRoleAssignmentsOnDataObject(
                        dataObjectId, RoleAssignmentListOptions.create().order(order))
                .map(ra -> ra.getRole().getName())
                .toList();
        assertThat(roleNames).isNotEmpty();
        assertThat(roleNames)
                .as("Role names are not sorted descending")
                .isSortedAccordingTo(Comparator.<String>naturalOrder().reversed());
    }

    @Test
    void updateAndListRoleAssigneesOnAccessControl() {
        Assumptions.assumeTrue(
                createdAccessControl != null, "Skipping: no access control available (permission denied during setup)");
        String accessControlId = createdAccessControl.getId();

        // Update Role Assignees On Access Control
        var role = roleClient.updateRoleAssigneesOnAccessControl(accessControlId, roleId, assigneeUserId);
        assertThat(role).isNotNull();
        assertThat(role.getId()).isEqualTo(roleId);

        // List Role Assignments On Access Control
        assertThat(roleClient.listRoleAssignmentsOnAccessControl(accessControlId))
                .as("Test user not found in role assignments on access control")
                .anyMatch(ra -> assignedTo(ra, assigneeUserId));

        // List Role Assignments On Access Control Filtered By Role
        var filter = new RoleAssignmentFilterInput();
        filter.setRole(roleId);
        var first = roleClient
                .listRoleAssignmentsOnAccessControl(
                        accessControlId, RoleAssignmentListOptions.create().filter(filter))
                .findFirst();
        assertThat(first)
                .as("No role assignments found on access control after filtering by role")
                .isPresent();
        assertThat(first.get().getRole().getId()).isEqualTo(roleId);
    }

    @Test
    void listRoleAssignmentsOnUser() {
        // Ensure the user has at least one assignment by assigning them on the data source first.
        roleClient.updateRoleAssigneesOnDataSource(createdDataSource.getId(), roleId, assigneeUserId);

        // List Role Assignments On User
        assertThat(roleClient.listRoleAssignmentsOnUser(assigneeUserId))
                .as("Expected role not found in assignments for user")
                .anyMatch(ra -> ra.getRole().getId().equals(roleId));

        // List Role Assignments On User Filtered By Role
        var filter = new RoleAssignmentFilterInput();
        filter.setRole(roleId);
        roleClient
                .listRoleAssignmentsOnUser(
                        assigneeUserId, RoleAssignmentListOptions.create().filter(filter))
                .forEach(ra -> assertThat(ra.getRole().getId()).isEqualTo(roleId));
    }
}
