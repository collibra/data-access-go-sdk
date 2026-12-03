package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;
import java.util.List;
import java.util.stream.Stream;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.exception.UnknownTypeException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.internal.Pagination;
import com.collibra.dataaccess.sdk.types.AccessControl;
import com.collibra.dataaccess.sdk.types.AccessControlConnection;
import com.collibra.dataaccess.sdk.types.AccessControlConnectionResult;
import com.collibra.dataaccess.sdk.types.AccessControlInput;
import com.collibra.dataaccess.sdk.types.AccessControlResult;
import com.collibra.dataaccess.sdk.types.AccessControlWithOptionalAccessRequests;
import com.collibra.dataaccess.sdk.types.AccessControlWithOptionalAccessRequestsResult;
import com.collibra.dataaccess.sdk.types.AccessWhatAccessControlItem;
import com.collibra.dataaccess.sdk.types.AccessWhatAccessControlItemConnection;
import com.collibra.dataaccess.sdk.types.AccessWhatDataObjectItem;
import com.collibra.dataaccess.sdk.types.AccessWhatDataObjectItemConnection;
import com.collibra.dataaccess.sdk.types.AccessWhoItem;
import com.collibra.dataaccess.sdk.types.AccessWhoItemConnection;
import com.collibra.dataaccess.sdk.types.DataObject;
import com.collibra.dataaccess.sdk.types.DataObjectConnection;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PageInfo;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;

/** Operations on access controls (grants and masks). */
public class AccessControlClient {
    /** Page size used when listing, like {@code internal.MaxPageSize} in the Go SDK. */
    private static final int MAX_PAGE_SIZE = 25;

    private static final String NOT_FOUND_TYPE = "NotFoundError";

    private final GraphQlClient client;

    /** Creates the client. */
    public AccessControlClient(GraphQlClient client) {
        this.client = client;
    }

    /**
     * Creates a new access control.
     *
     * @param input the access control to create
     * @return the created access control
     * @throws PermissionDeniedException when the caller may not create access controls
     * @throws InvalidInputException when the input is rejected
     */
    public AccessControl createAccessControl(AccessControlInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("ap", input);
        var response = client.execute("CreateAccessControl", variables);
        return switch (response.get("createAccessControl", AccessControlWithOptionalAccessRequestsResult.class)) {
            case AccessControl ac -> ac;
            case AccessControlWithOptionalAccessRequests withRequests -> withRequests.getAccessControl();
            case PermissionDeniedError e -> throw new PermissionDeniedException("createAccessControl", e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Updates an existing access control.
     *
     * @param id the id of the access control
     * @param input the new values
     * @return the updated access control
     * @throws PermissionDeniedException when the caller may not update the access control
     * @throws InvalidInputException when the input is rejected
     * @throws NotFoundException when the access control does not exist
     */
    public AccessControl updateAccessControl(String id, AccessControlInput input) {
        return updateAccessControl(id, input, null);
    }

    /**
     * Updates an existing access control.
     *
     * @param id the id of the access control
     * @param input the new values
     * @param options extra options, may be {@code null}
     * @return the updated access control
     * @throws PermissionDeniedException when the caller may not update the access control
     * @throws InvalidInputException when the input is rejected
     * @throws NotFoundException when the access control does not exist
     */
    public AccessControl updateAccessControl(String id, AccessControlInput input, UpdateAccessControlOptions options) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        variables.put("ap", input);
        variables.put("overrideLocks", overrideLocks(options));
        var response = client.execute("UpdateAccessControl", variables);
        return switch (response.get("updateAccessControl", AccessControlWithOptionalAccessRequestsResult.class)) {
            case AccessControl ac -> ac;
            case AccessControlWithOptionalAccessRequests withRequests -> withRequests.getAccessControl();
            case PermissionDeniedError e -> throw new PermissionDeniedException("updateAccessControl", e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Deletes an existing access control.
     *
     * @param id the id of the access control
     * @throws PermissionDeniedException when the caller may not delete the access control
     * @throws NotFoundException when the access control does not exist
     * @throws InvalidInputException when the input is rejected
     */
    public void deleteAccessControl(String id) {
        deleteAccessControl(id, null);
    }

    /**
     * Deletes an existing access control.
     *
     * @param id the id of the access control
     * @param options extra options, may be {@code null}
     * @throws PermissionDeniedException when the caller may not delete the access control
     * @throws NotFoundException when the access control does not exist
     * @throws InvalidInputException when the input is rejected
     */
    public void deleteAccessControl(String id, UpdateAccessControlOptions options) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        variables.put("overrideLocks", overrideLocks(options));
        var response = client.execute("DeleteAccessControl", variables);
        switch (response.get("deleteAccessControl", AccessControlResult.class)) {
            case AccessControl ignored -> {}
            case PermissionDeniedError e -> throw new PermissionDeniedException("deleteAccessControl", e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        }
    }

    /**
     * Activates an access control.
     *
     * @param id the id of the access control
     * @return the activated access control
     * @throws NotFoundException when the access control does not exist
     * @throws PermissionDeniedException when the caller may not activate the access control
     */
    public AccessControl activateAccessControl(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("ActivateAccessControl", variables);
        return switch (response.get("activateAccessControl", AccessControlResult.class)) {
            case AccessControl ac -> ac;
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e ->
                throw new PermissionDeniedException("activateAccessControl", e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Deactivates an access control.
     *
     * @param id the id of the access control
     * @return the deactivated access control
     * @throws NotFoundException when the access control does not exist
     * @throws PermissionDeniedException when the caller may not deactivate the access control
     */
    public AccessControl deactivateAccessControl(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("DeactivateAccessControl", variables);
        return switch (response.get("deactivateAccessControl", AccessControlResult.class)) {
            case AccessControl ac -> ac;
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e ->
                throw new PermissionDeniedException("deactivateAccessControl", e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Returns a specific access control.
     *
     * @param id the id of the access control
     * @return the access control
     * @throws NotFoundException when the access control does not exist
     * @throws PermissionDeniedException when the caller may not read the access control
     */
    public AccessControl getAccessControl(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("GetAccessControl", variables);
        return switch (response.get("accessControl", AccessControlResult.class)) {
            case AccessControl ac -> ac;
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e -> throw new PermissionDeniedException("getAccessControl", e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Lists all access controls, loading pages lazily.
     *
     * @return the access controls; errors are thrown by the stream's terminal operation
     */
    public Stream<AccessControl> listAccessControls() {
        return listAccessControls(null);
    }

    /**
     * Lists access controls, loading pages lazily.
     *
     * @param options ordering and filter, may be {@code null}
     * @return the access controls; errors are thrown by the stream's terminal operation
     */
    public Stream<AccessControl> listAccessControls(AccessControlListOptions options) {
        var opts = options == null ? AccessControlListOptions.builder().build() : options;
        return Pagination.stream(
                cursor -> {
                    var variables = pageVariables(cursor);
                    variables.put("filter", opts.getFilter());
                    variables.put("order", orNull(opts.getOrder()));
                    var response = client.execute("ListAccessControls", variables);
                    return switch (response.get("accessControls", AccessControlConnectionResult.class)) {
                        case AccessControlConnection page -> page(page.getPageInfo(), page.getEdges());
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("listAccessControls", e.getMessage());
                        case null -> throw new UnexpectedResponseException(null);
                        case Object other -> throw new UnexpectedResponseException(other);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /**
     * Returns all who items of an access control.
     *
     * @param id the id of the access control
     * @return the who items; errors are thrown by the stream's terminal operation
     */
    public Stream<AccessWhoItem> getAccessControlWhoList(String id) {
        return getAccessControlWhoList(id, null);
    }

    /**
     * Returns all who items of an access control.
     *
     * @param id the id of the access control
     * @param options ordering, may be {@code null}
     * @return the who items; errors are thrown by the stream's terminal operation
     */
    public Stream<AccessWhoItem> getAccessControlWhoList(String id, AccessControlWhoListOptions options) {
        var opts = options == null ? AccessControlWhoListOptions.builder().build() : options;
        return Pagination.stream(
                cursor -> {
                    var variables = pageVariables(cursor);
                    variables.put("id", id);
                    variables.put("order", orNull(opts.getOrder()));
                    var response = client.execute("GetAccessControlWhoList", variables);
                    return switch (response.get("accessControl", AccessControlResult.class)) {
                        case AccessControl ac ->
                            switch (ac.getWhoList()) {
                                case AccessWhoItemConnection page -> page(page.getPageInfo(), page.getEdges());
                                case PermissionDeniedError e ->
                                    throw new PermissionDeniedException("getAccessControlWhoList", e.getMessage());
                                case null -> throw new UnexpectedResponseException(null);
                                case Object other -> throw new UnexpectedResponseException(other);
                            };
                        case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("getAccessControlWhoList", e.getMessage());
                        case null -> throw unknownType(null);
                        case Object other -> throw unknownType(other);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /**
     * Returns all what data objects of an access control.
     *
     * @param id the id of the access control
     * @return the what items; errors are thrown by the stream's terminal operation
     */
    public Stream<AccessWhatDataObjectItem> getAccessControlWhatDataObjectList(String id) {
        return getAccessControlWhatDataObjectList(id, null);
    }

    /**
     * Returns all what data objects of an access control.
     *
     * @param id the id of the access control
     * @param options ordering and filter, may be {@code null}
     * @return the what items; errors are thrown by the stream's terminal operation
     */
    public Stream<AccessWhatDataObjectItem> getAccessControlWhatDataObjectList(
            String id, AccessControlWhatListOptions options) {
        var opts = options == null ? AccessControlWhatListOptions.builder().build() : options;
        return Pagination.stream(
                cursor -> {
                    var variables = pageVariables(cursor);
                    variables.put("id", id);
                    variables.put("filter", opts.getFilter());
                    variables.put("order", orNull(opts.getOrder()));
                    var response = client.execute("GetAccessControlWhatDataObjectList", variables);
                    return switch (response.get("accessControl", AccessControlResult.class)) {
                        case AccessControl ac ->
                            switch (ac.getWhatDataObjects()) {
                                case AccessWhatDataObjectItemConnection page ->
                                    page(page.getPageInfo(), page.getEdges());
                                case PermissionDeniedError e ->
                                    throw new PermissionDeniedException(
                                            "getAccessControlWhatDataObjectList", e.getMessage());
                                case null -> throw new UnexpectedResponseException(null);
                                case Object other -> throw new UnexpectedResponseException(other);
                            };
                        case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("getAccessControlWhatDataObjectList", e.getMessage());
                        case null -> throw unknownType(null);
                        case Object other -> throw unknownType(other);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /**
     * Returns all what access controls of an access control.
     *
     * @param id the id of the access control
     * @return the what items; errors are thrown by the stream's terminal operation
     */
    public Stream<AccessWhatAccessControlItem> getAccessControlWhatAccessControlList(String id) {
        return getAccessControlWhatAccessControlList(id, null);
    }

    /**
     * Returns all what access controls of an access control.
     *
     * @param id the id of the access control
     * @param options ordering and filter, may be {@code null}
     * @return the what items; errors are thrown by the stream's terminal operation
     */
    public Stream<AccessWhatAccessControlItem> getAccessControlWhatAccessControlList(
            String id, AccessControlWhatAccessControlListOptions options) {
        var opts = options == null
                ? AccessControlWhatAccessControlListOptions.builder().build()
                : options;
        return Pagination.stream(
                cursor -> {
                    var variables = pageVariables(cursor);
                    variables.put("id", id);
                    variables.put("order", orNull(opts.getOrder()));
                    variables.put("filter", opts.getFilter());
                    var response = client.execute("GetAccessControlWhatAccessControls", variables);
                    return switch (response.get("accessControl", AccessControlResult.class)) {
                        case AccessControl ac ->
                            switch (ac.getWhatAccessControls()) {
                                case AccessWhatAccessControlItemConnection page ->
                                    page(page.getPageInfo(), page.getEdges());
                                case PermissionDeniedError e ->
                                    throw new PermissionDeniedException(
                                            "getAccessControlWhatAccessControls", e.getMessage());
                                case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
                                case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
                                case null -> throw unknownType(null);
                                case Object other -> throw unknownType(other);
                            };
                        case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("accessControl", e.getMessage());
                        case null -> throw unknownType(null);
                        case Object other -> throw unknownType(other);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /**
     * Returns the data objects in the scope of an ABAC what rule of an access control.
     *
     * @param id the id of the access control
     * @param abacRule the id of the ABAC rule
     * @return the data objects; errors are thrown by the stream's terminal operation
     */
    public Stream<DataObject> getAccessControlAbacWhatScope(String id, String abacRule) {
        return getAccessControlAbacWhatScope(id, abacRule, null);
    }

    /**
     * Returns the data objects in the scope of an ABAC what rule of an access control.
     *
     * @param id the id of the access control
     * @param abacRule the id of the ABAC rule
     * @param options ordering and search term, may be {@code null}
     * @return the data objects; errors are thrown by the stream's terminal operation
     */
    public Stream<DataObject> getAccessControlAbacWhatScope(
            String id, String abacRule, AccessControlAbacWhatScopeListOptions options) {
        var opts = options == null
                ? AccessControlAbacWhatScopeListOptions.builder().build()
                : options;
        return Pagination.stream(
                cursor -> {
                    var variables = pageVariables(cursor);
                    variables.put("id", id);
                    variables.put("search", opts.getSearch());
                    variables.put("abacRule", abacRule);
                    variables.put("order", orNull(opts.getOrder()));
                    var response = client.execute("ListAccessControlAbacWhatScope", variables);
                    return switch (response.get("accessControl", AccessControlResult.class)) {
                        case AccessControl ac ->
                            switch (ac.getWhatAbacScope()) {
                                case DataObjectConnection page -> page(page.getPageInfo(), page.getEdges());
                                case PermissionDeniedError e ->
                                    throw new PermissionDeniedException(
                                            "accessControlWhatAbacScopeList", e.getMessage());
                                case null -> throw unknownType(null);
                                case Object other -> throw unknownType(other);
                            };
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("accessControl", e.getMessage());
                        case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
                        case null -> throw unknownType(null);
                        case Object other -> throw unknownType(other);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    private static boolean overrideLocks(UpdateAccessControlOptions options) {
        return options != null && options.isOverrideLocks();
    }

    private static HashMap<String, Object> pageVariables(String cursor) {
        var variables = new HashMap<String, Object>();
        variables.put("after", cursor);
        variables.put("limit", MAX_PAGE_SIZE);
        return variables;
    }

    private static <T> List<T> orNull(List<T> list) {
        return list.isEmpty() ? null : list;
    }

    private static <E> Pagination.Page<E> page(PageInfo info, List<E> edges) {
        boolean hasNext = info != null && Boolean.TRUE.equals(info.getHasNextPage());
        return new Pagination.Page<>(hasNext, edges);
    }

    private static UnknownTypeException unknownType(Object value) {
        return new UnknownTypeException(
                "unexpected type '" + (value == null ? "null" : value.getClass().getName()) + "'");
    }
}
