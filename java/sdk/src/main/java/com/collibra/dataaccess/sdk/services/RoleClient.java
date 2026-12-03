package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;
import java.util.List;
import java.util.stream.Stream;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.internal.Pagination;
import com.collibra.dataaccess.sdk.types.AccessControl;
import com.collibra.dataaccess.sdk.types.AccessControlResult;
import com.collibra.dataaccess.sdk.types.DataObject;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.DataSourceResult;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;
import com.collibra.dataaccess.sdk.types.Role;
import com.collibra.dataaccess.sdk.types.RoleAssignment;
import com.collibra.dataaccess.sdk.types.RoleAssignmentConnection;
import com.collibra.dataaccess.sdk.types.RoleAssignmentConnectionResult;
import com.collibra.dataaccess.sdk.types.RoleAssignmentEdge;
import com.collibra.dataaccess.sdk.types.RoleResult;
import com.collibra.dataaccess.sdk.types.User;
import com.collibra.dataaccess.sdk.types.UserResult;

/** Operations on roles and role assignments. */
public class RoleClient {
    private static final String NOT_FOUND_TYPE = "NotFoundError";
    private static final int MAX_PAGE_SIZE = 25;

    private final GraphQlClient client;

    /** Creates the client. */
    public RoleClient(GraphQlClient client) {
        this.client = client;
    }

    /**
     * Returns a role by id.
     *
     * @param id the id of the role
     * @return the role
     */
    public Role getRole(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        return client.execute("GetRole", variables).get("role", Role.class);
    }

    /** Lists all role assignments. See {@link #listRoleAssignments(RoleAssignmentListOptions)}. */
    public Stream<RoleAssignment> listRoleAssignments() {
        return listRoleAssignments(RoleAssignmentListOptions.create());
    }

    /**
     * Lists role assignments, loading pages lazily. Errors surface from the stream's terminal
     * operation as {@link InvalidInputException}, {@link NotFoundException}, {@link
     * PermissionDeniedException} or {@link UnexpectedResponseException}.
     *
     * @param options the order and filter of the listing
     */
    public Stream<RoleAssignment> listRoleAssignments(RoleAssignmentListOptions options) {
        return stream(cursor -> {
            var response = client.execute("ListRoleAssignments", variables(cursor, options));
            var result = response.get("roleAssignments", RoleAssignmentConnectionResult.class);
            return toPage(result, "", NOT_FOUND_TYPE, "listRoleAssignments", true);
        });
    }

    /** Lists the role assignments on a data object. See {@link #listRoleAssignments}. */
    public Stream<RoleAssignment> listRoleAssignmentsOnDataObject(String objectId) {
        return listRoleAssignmentsOnDataObject(objectId, RoleAssignmentListOptions.create());
    }

    /**
     * Lists the role assignments on a data object, loading pages lazily. Errors surface from the
     * stream's terminal operation, as for {@link #listRoleAssignments(RoleAssignmentListOptions)}.
     *
     * @param objectId the id of the data object
     * @param options the order and filter of the listing
     */
    public Stream<RoleAssignment> listRoleAssignmentsOnDataObject(String objectId, RoleAssignmentListOptions options) {
        return stream(cursor -> {
            var variables = variables(cursor, options);
            variables.put("doId", objectId);
            var response = client.execute("ListRoleAssignmentsOnDataObject", variables);
            var dataObject = response.get("dataObject", DataObject.class);
            var result = dataObject == null ? null : dataObject.getRoleAssignments();
            return toPage(result, objectId, NOT_FOUND_TYPE, "listRoleAssignmentsOnDataObject", true);
        });
    }

    /** Lists the role assignments on a data source. See {@link #listRoleAssignments}. */
    public Stream<RoleAssignment> listRoleAssignmentsOnDataSource(String dataSourceId) {
        return listRoleAssignmentsOnDataSource(dataSourceId, RoleAssignmentListOptions.create());
    }

    /**
     * Lists the role assignments on a data source, loading pages lazily. Errors surface from the
     * stream's terminal operation, as for {@link #listRoleAssignments(RoleAssignmentListOptions)}.
     *
     * @param dataSourceId the id of the data source
     * @param options the order and filter of the listing
     */
    public Stream<RoleAssignment> listRoleAssignmentsOnDataSource(
            String dataSourceId, RoleAssignmentListOptions options) {
        return stream(cursor -> {
            var variables = variables(cursor, options);
            variables.put("dsId", dataSourceId);
            var response = client.execute("ListRoleAssignmentsOnDataSource", variables);
            return onParent(
                    response.get("dataSource", DataSourceResult.class),
                    dataSourceId,
                    "listRoleAssignmentsOnDataSource",
                    false);
        });
    }

    /** Lists the role assignments on an access control. See {@link #listRoleAssignments}. */
    public Stream<RoleAssignment> listRoleAssignmentsOnAccessControl(String accessControlId) {
        return listRoleAssignmentsOnAccessControl(accessControlId, RoleAssignmentListOptions.create());
    }

    /**
     * Lists the role assignments on an access control, loading pages lazily. Errors surface from the
     * stream's terminal operation, as for {@link #listRoleAssignments(RoleAssignmentListOptions)}.
     *
     * @param accessControlId the id of the access control
     * @param options the order and filter of the listing
     */
    public Stream<RoleAssignment> listRoleAssignmentsOnAccessControl(
            String accessControlId, RoleAssignmentListOptions options) {
        return stream(cursor -> {
            var variables = variables(cursor, options);
            variables.put("apId", accessControlId);
            var response = client.execute("ListRoleAssignmentsOnAccessControl", variables);
            return onParent(
                    response.get("accessControl", AccessControlResult.class),
                    accessControlId,
                    "listRoleAssignmentsOnAccessControl",
                    true);
        });
    }

    /** Lists the role assignments of a user. See {@link #listRoleAssignments}. */
    public Stream<RoleAssignment> listRoleAssignmentsOnUser(String userId) {
        return listRoleAssignmentsOnUser(userId, RoleAssignmentListOptions.create());
    }

    /**
     * Lists the role assignments of a user, loading pages lazily. Errors surface from the stream's
     * terminal operation, as for {@link #listRoleAssignments(RoleAssignmentListOptions)}.
     *
     * @param userId the id of the user
     * @param options the order and filter of the listing
     */
    public Stream<RoleAssignment> listRoleAssignmentsOnUser(String userId, RoleAssignmentListOptions options) {
        return stream(cursor -> {
            var variables = variables(cursor, options);
            variables.put("userId", userId);
            var response = client.execute("ListRoleAssignmentsOnUser", variables);
            return onParent(response.get("user", UserResult.class), userId, "listRoleAssignmentsOnUser", false);
        });
    }

    /**
     * Replaces the assignees of a role on a data object. Existing role assignments are overwritten.
     *
     * @param doId the id of the data object
     * @param roleId the id of the role to assign
     * @param assignees the ids of the users to assign the role to
     * @return the role
     * @throws PermissionDeniedException when the caller may not update the assignees
     * @throws NotFoundException when the data object, role or an assignee does not exist
     * @throws UnexpectedResponseException on an unknown result type
     */
    public Role updateRoleAssigneesOnDataObject(String doId, String roleId, String... assignees) {
        return updateAssignees(
                "UpdateRoleAssigneesOnDataObject", "doId", doId, roleId, assignees, "updateRoleAssigneesOnDataObject");
    }

    /**
     * Replaces the assignees of a role on a data source. Existing role assignments are overwritten.
     *
     * @param dataSourceId the id of the data source
     * @param roleId the id of the role to assign
     * @param assignees the ids of the users to assign the role to
     * @return the role
     * @throws PermissionDeniedException when the caller may not update the assignees
     * @throws NotFoundException when the data source, role or an assignee does not exist
     * @throws UnexpectedResponseException on an unknown result type
     */
    public Role updateRoleAssigneesOnDataSource(String dataSourceId, String roleId, String... assignees) {
        return updateAssignees(
                "UpdateRoleAssigneesOnDataSource",
                "dsId",
                dataSourceId,
                roleId,
                assignees,
                "updateRoleAssigneesOnDataSource");
    }

    /**
     * Replaces the assignees of a role on an access control. Existing role assignments are
     * overwritten.
     *
     * @param accessControlId the id of the access control
     * @param roleId the id of the role to assign
     * @param assignees the ids of the users to assign the role to
     * @return the role
     * @throws PermissionDeniedException when the caller may not update the assignees
     * @throws NotFoundException when the access control, role or an assignee does not exist
     * @throws UnexpectedResponseException on an unknown result type
     */
    public Role updateRoleAssigneesOnAccessControl(String accessControlId, String roleId, String... assignees) {
        return updateAssignees(
                "UpdateRoleAssigneesOnAccessControl",
                "apId",
                accessControlId,
                roleId,
                assignees,
                "updateRoleAssigneesOnAccessControl");
    }

    private Role updateAssignees(
            String operation, String idVariable, String id, String roleId, String[] assignees, String rootField) {
        var variables = new HashMap<String, Object>();
        variables.put(idVariable, id);
        variables.put("roleID", roleId);
        variables.put("assignees", List.of(assignees));
        var response = client.execute(operation, variables);
        return switch (response.get(rootField, RoleResult.class)) {
            case Role role -> role;
            case PermissionDeniedError e -> throw new PermissionDeniedException(rootField, e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    private static Stream<RoleAssignment> stream(
            java.util.function.Function<String, Pagination.Page<RoleAssignmentEdge>> loadPage) {
        return Pagination.stream(loadPage, RoleClient::toItem);
    }

    private static HashMap<String, Object> variables(String cursor, RoleAssignmentListOptions o) {
        var variables = new HashMap<String, Object>();
        variables.put("after", cursor);
        variables.put("limit", MAX_PAGE_SIZE);
        variables.put("filter", o.getFilter());
        variables.put("order", o.getOrder().isEmpty() ? null : o.getOrder());
        return variables;
    }

    private static Pagination.Item<RoleAssignment> toItem(RoleAssignmentEdge edge) {
        return new Pagination.Item<>(edge.getCursor(), edge.getNode());
    }

    /** Reads the role assignments of a parent that can be an error or the parent itself. */
    private static Pagination.Page<RoleAssignmentEdge> onParent(
            Object parent, String id, String operation, boolean innerInvalidInput) {
        switch (parent) {
            case DataSource ds -> {
                // Inner errors report the parent's type name, like the Go SDK does for data sources.
                return toPage(ds.getRoleAssignments(), id, "DataSource", operation, innerInvalidInput);
            }
            case AccessControl ac -> {
                return toPage(ac.getRoleAssignments(), id, NOT_FOUND_TYPE, operation, innerInvalidInput);
            }
            case User user -> {
                return toPage(user.getRoleAssignments(), id, NOT_FOUND_TYPE, operation, innerInvalidInput);
            }
            case PermissionDeniedError e -> throw new PermissionDeniedException(operation, e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e
            when parent instanceof InvalidInputError && operation.endsWith("OnUser") ->
                throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            default -> throw new UnexpectedResponseException(parent.getClass().getSimpleName());
        }
    }

    private static Pagination.Page<RoleAssignmentEdge> toPage(
            RoleAssignmentConnectionResult result,
            String id,
            String notFoundType,
            String operation,
            boolean invalidInputIsExpected) {
        return switch (result) {
            case RoleAssignmentConnection c ->
                new Pagination.Page<>(
                        c.getPageInfo() != null
                                && Boolean.TRUE.equals(c.getPageInfo().getHasNextPage()),
                        c.getEdges());
            case InvalidInputError e when invalidInputIsExpected -> throw new InvalidInputException(e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, notFoundType, e.getMessage());
            case PermissionDeniedError e -> throw new PermissionDeniedException(operation, e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }
}
