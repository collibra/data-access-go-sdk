package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;
import java.util.Optional;
import java.util.stream.Stream;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.DataAccessException;
import com.collibra.dataaccess.sdk.exception.GraphQlErrorException;
import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.internal.Pagination;
import com.collibra.dataaccess.sdk.types.DataObject;
import com.collibra.dataaccess.sdk.types.DataObjectConnection;
import com.collibra.dataaccess.sdk.types.DataObjectConnectionResult;
import com.collibra.dataaccess.sdk.types.DataSourceResult;
import com.collibra.dataaccess.sdk.types.GroupedDataAccessReturnItem;
import com.collibra.dataaccess.sdk.types.GroupedDataAccessReturnItemConnection;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;

/** Operations on data objects. */
public class DataObjectClient {
    private static final int PAGE_SIZE = 25;
    private static final String NOT_FOUND_CODE = "NOT_FOUND";
    private static final String NOT_FOUND_TYPE = "NotFoundError";

    private final GraphQlClient client;

    /** Creates the client. */
    public DataObjectClient(GraphQlClient client) {
        this.client = client;
    }

    /**
     * Returns a data object by id.
     *
     * @throws UnexpectedResponseException when the server returns no data object
     */
    public DataObject getDataObject(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("dataObjectId", id);
        var response = client.execute("GetDataObject", variables);
        var dataObject = response.get("dataObject", DataObject.class);
        if (dataObject == null) {
            throw new UnexpectedResponseException(null);
        }
        return dataObject;
    }

    /**
     * Lists all data objects, in the default order and without a filter.
     *
     * @see #listDataObjects(DataObjectListOptions)
     */
    public Stream<DataObject> listDataObjects() {
        return listDataObjects(new DataObjectListOptions());
    }

    /**
     * Lists data objects. Pages are loaded lazily as the stream is consumed, and a failure to load a
     * page is thrown from the stream's terminal operation.
     *
     * @param options the order and filter, or {@code null} for none
     * @throws InvalidInputException when the server rejects the filter
     * @throws NotFoundException when the server reports that something referenced was not found
     * @throws PermissionDeniedException when the caller may not list data objects
     */
    public Stream<DataObject> listDataObjects(DataObjectListOptions options) {
        var effective = options == null ? new DataObjectListOptions() : options;
        var filter = effective.getFilter();
        var order = effective.getOrder();

        return Pagination.stream(
                cursor -> {
                    var variables = new HashMap<String, Object>();
                    variables.put("after", cursor);
                    variables.put("limit", PAGE_SIZE);
                    variables.put("filter", filter);
                    variables.put("order", order.isEmpty() ? null : order);
                    var response = client.execute("ListDataObjects", variables);
                    return switch (response.get("dataObjects", DataObjectConnectionResult.class)) {
                        case DataObjectConnection connection ->
                            new Pagination.Page<>(
                                    connection.getPageInfo() != null
                                            && Boolean.TRUE.equals(
                                                    connection.getPageInfo().getHasNextPage()),
                                    connection.getEdges());
                        case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
                        case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("dataObjectByExternalId", e.getMessage());
                        case Object other -> throw new UnexpectedResponseException(other);
                        case null -> throw new UnexpectedResponseException(null);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /**
     * Returns the access grants on the data object, one item per user that has access, for the
     * default order and without a filter.
     *
     * @see #getDataObjectAccessList(String, DataObjectAccessListOptions)
     */
    public Stream<GroupedDataAccessReturnItem> getDataObjectAccessList(String dataObjectId) {
        return getDataObjectAccessList(dataObjectId, new DataObjectAccessListOptions());
    }

    /**
     * Returns the access grants on the data object, one item per user that has access. Each item
     * carries the permissions granted and the access controls that grant them (in trimmed form: id,
     * name, action, state, category).
     *
     * <p>To answer "does user Y have access to this data object and through which roles?", stream the
     * result and match {@code item.getUser().getId()} against Y. For the current caller, resolve Y
     * via the user client's {@code getCurrentUser} first. {@link #getUserAccessToDataObject} wraps
     * this pattern.
     *
     * <p>Note on {@code expiresAt}: the field on each item is only filled in when there is exactly
     * one item in {@code nearestAccessControls}. When access is granted through multiple access
     * controls it is {@code null} and per-access-control expirations are not surfaced by this query.
     *
     * <p>Pages are loaded lazily; a failure to load a page is thrown from the stream's terminal
     * operation.
     *
     * @param options the order and filter, or {@code null} for none
     * @throws NotFoundException when the data object does not exist, whether the server reports it as
     *     a result or as a raw GraphQL error
     * @throws PermissionDeniedException when the caller may not see the access list
     * @throws InvalidInputException when the server rejects the filter
     */
    public Stream<GroupedDataAccessReturnItem> getDataObjectAccessList(
            String dataObjectId, DataObjectAccessListOptions options) {
        var effective = options == null ? new DataObjectAccessListOptions() : options;
        var filter = effective.getFilter();
        var order = effective.getOrder();

        return Pagination.stream(
                cursor -> {
                    var variables = new HashMap<String, Object>();
                    variables.put("dataObjectId", dataObjectId);
                    variables.put("after", cursor);
                    variables.put("limit", PAGE_SIZE);
                    variables.put("filter", filter);
                    variables.put("order", order.isEmpty() ? null : order);

                    com.collibra.dataaccess.sdk.internal.GraphQlResponse response;
                    try {
                        response = client.execute("GetDataObjectAccessList", variables);
                    } catch (ClientException e) {
                        Optional<String> message = notFoundGraphQlMessage(e);
                        if (message.isPresent()) {
                            throw new NotFoundException(dataObjectId, NOT_FOUND_TYPE, message.get());
                        }
                        throw e;
                    }

                    var dataObject = response.get("dataObject", DataObject.class);
                    return switch (dataObject == null ? null : dataObject.getDistinctAccess()) {
                        case GroupedDataAccessReturnItemConnection page ->
                            new Pagination.Page<>(
                                    page.getPageInfo() != null
                                            && Boolean.TRUE.equals(
                                                    page.getPageInfo().getHasNextPage()),
                                    page.getEdges());
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("getDataObjectAccessList", e.getMessage());
                        case NotFoundError e ->
                            throw new NotFoundException(dataObjectId, NOT_FOUND_TYPE, e.getMessage());
                        case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
                        case Object other -> throw new UnexpectedResponseException(other);
                        case null -> throw new UnexpectedResponseException(null);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /**
     * Returns the access (permissions and granting access controls) that user {@code userId} has on
     * the given data object, in the default order and without a filter.
     *
     * @see #getUserAccessToDataObject(String, String, DataObjectAccessListOptions)
     */
    public GroupedDataAccessReturnItem getUserAccessToDataObject(String dataObjectId, String userId) {
        return getUserAccessToDataObject(dataObjectId, userId, new DataObjectAccessListOptions());
    }

    /**
     * Returns the access (permissions and granting access controls) that user {@code userId} has on
     * the given data object.
     *
     * <p>This is a convenience wrapper around {@link #getDataObjectAccessList} that streams the
     * result and matches on {@code item.getUser().getId()}. Filter and ordering options are forwarded
     * to the underlying call. See {@link #getDataObjectAccessList} for the note on {@code expiresAt}.
     *
     * @param options the order and filter, or {@code null} for none
     * @return the access, or {@code null} when the user has no access
     * @throws NotFoundException when the data object does not exist
     */
    public GroupedDataAccessReturnItem getUserAccessToDataObject(
            String dataObjectId, String userId, DataObjectAccessListOptions options) {
        try (var items = getDataObjectAccessList(dataObjectId, options)) {
            return items.filter(item -> item.getUser() != null
                            && userId.equals(item.getUser().getId()))
                    .findFirst()
                    .orElse(null);
        }
    }

    /**
     * Returns the id of the data object with the given full name and data source.
     *
     * @param fullName the full name of the data object
     * @param dataSource the id of the data source
     * @throws NotFoundException when the data source does not exist
     * @throws DataAccessException when there is not exactly one matching data object
     * @throws InvalidInputException when the server rejects the lookup
     * @throws PermissionDeniedException when the caller may not look up data objects
     */
    public String getDataObjectIdByName(String fullName, String dataSource) {
        return getDataObjectIdByName(fullName, dataSource, new DataObjectByExternalIdOptions());
    }

    /**
     * Returns the id of the data object with the given full name and data source.
     *
     * @param fullName the full name of the data object
     * @param dataSource the id of the data source
     * @param options the lookup options, or {@code null} for the defaults
     * @throws NotFoundException when the data source does not exist
     * @throws DataAccessException when there is not exactly one matching data object
     * @throws InvalidInputException when the server rejects the lookup
     * @throws PermissionDeniedException when the caller may not look up data objects
     */
    public String getDataObjectIdByName(String fullName, String dataSource, DataObjectByExternalIdOptions options) {
        var effective = options == null ? new DataObjectByExternalIdOptions() : options;
        var variables = new HashMap<String, Object>();
        variables.put("fullname", fullName);
        variables.put("dataSourceId", dataSource);
        variables.put("includeDataSource", effective.isIncludeDataSource());
        var response = client.execute("DataObjectByExternalId", variables);

        switch (response.get("dataObjects", DataObjectConnectionResult.class)) {
            case DataObjectConnection connection -> {
                var edges = connection.getEdges() == null
                        ? java.util.List.<com.collibra.dataaccess.sdk.types.DataObjectEdge>of()
                        : connection.getEdges();
                if (edges.size() != 1 || edges.get(0).getNode() == null) {
                    NotFoundException notFound = findMissingDataSource(dataSource);
                    if (notFound != null) {
                        throw notFound;
                    }
                    throw new DataAccessException("expected 1 data object but got %d".formatted(edges.size()));
                }
                return edges.get(0).getNode().getId();
            }
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e ->
                throw new PermissionDeniedException("dataObjectByExternalId", e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        }
    }

    /**
     * Checks whether {@code dataSourceId} refers to an existing data source, returning a {@link
     * NotFoundException} if it does not. Returns {@code null} if the data source exists or if the
     * existence check itself fails, so callers can fall back to their own error in that case.
     */
    private NotFoundException findMissingDataSource(String dataSourceId) {
        var variables = new HashMap<String, Object>();
        variables.put("id", dataSourceId);
        try {
            var response = client.execute("GetDataSource", variables);
            if (response.get("dataSource", DataSourceResult.class) instanceof NotFoundError notFound) {
                return new NotFoundException(dataSourceId, NOT_FOUND_TYPE, notFound.getMessage());
            }
        } catch (ClientException e) {
            // The existence check is best-effort; the caller falls back to its own error.
            return null;
        }
        return null;
    }

    /**
     * Inspects a client error for a GraphQL error signaling that the requested entity does not exist,
     * and returns its server message. The Java client keeps only the error messages (one per line),
     * so only the {@code (NOT_FOUND)} message suffix is recognised, not the error code.
     */
    private static Optional<String> notFoundGraphQlMessage(ClientException error) {
        if (!(error instanceof GraphQlErrorException graphQl)) {
            return Optional.empty();
        }
        for (GraphQlErrorException.GraphQlError graphQlError : graphQl.getErrors()) {
            if (graphQlError.extensions().get("code") instanceof String code && code.equalsIgnoreCase(NOT_FOUND_CODE)) {
                return Optional.of(graphQlError.message());
            }
            if (graphQlError.message().endsWith("(" + NOT_FOUND_CODE + ")")) {
                return Optional.of(graphQlError.message());
            }
        }
        return Optional.empty();
    }
}
