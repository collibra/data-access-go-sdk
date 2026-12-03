package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.stream.Stream;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.internal.Json;
import com.collibra.dataaccess.sdk.internal.Pagination;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.DataSourceConnection;
import com.collibra.dataaccess.sdk.types.DataSourceConnectionResult;
import com.collibra.dataaccess.sdk.types.DataSourceInput;
import com.collibra.dataaccess.sdk.types.DataSourceMetaDataInput;
import com.collibra.dataaccess.sdk.types.DataSourceResult;
import com.collibra.dataaccess.sdk.types.DataSourceSyncRequest;
import com.collibra.dataaccess.sdk.types.DeleteDataSource;
import com.collibra.dataaccess.sdk.types.DeleteDataSourceResult;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.MaskingMetadata;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;
import com.collibra.dataaccess.sdk.types.SyncParameterValueInput;
import com.collibra.dataaccess.sdk.types.SyncParameterValuesInput;
import com.fasterxml.jackson.core.JsonProcessingException;

/** Operations on data sources. */
public class DataSourceClient {
    private static final int PAGE_SIZE = 25;
    private static final String NOT_FOUND_TYPE = "NotFoundError";

    private final GraphQlClient client;

    /** Creates the client. */
    public DataSourceClient(GraphQlClient client) {
        this.client = client;
    }

    /**
     * Creates a new data source.
     *
     * @return the newly created data source
     * @throws NotFoundException when the server reports that something referenced was not found
     * @throws PermissionDeniedException when the caller may not create data sources
     */
    public DataSource createDataSource(DataSourceInput ds) {
        var variables = new HashMap<String, Object>();
        variables.put("input", ds);
        var response = client.execute("CreateDataSource", variables);
        return switch (response.get("createDataSource", DataSourceResult.class)) {
            case DataSource created -> created;
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e -> throw new PermissionDeniedException("createDataSource", e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        };
    }

    /**
     * Updates an existing data source.
     *
     * @return the updated data source
     * @throws NotFoundException when the data source does not exist
     * @throws PermissionDeniedException when the caller may not update it
     */
    public DataSource updateDataSource(String id, DataSourceInput ds) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        variables.put("input", ds);
        var response = client.execute("UpdateDataSource", variables);
        return switch (response.get("updateDataSource", DataSourceResult.class)) {
            case DataSource updated -> updated;
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e -> throw new PermissionDeniedException("updateDataSource", e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        };
    }

    /**
     * Deletes an existing data source.
     *
     * @throws PermissionDeniedException when the caller may not delete it, which is also what the
     *     server answers for a data source that does not exist
     */
    public void deleteDataSource(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("DeleteDataSource", variables);
        switch (response.get("deleteDataSource", DeleteDataSourceResult.class)) {
            case DeleteDataSource ignored -> {}
            case PermissionDeniedError e -> throw new PermissionDeniedException("deleteDataSource", e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        }
    }

    /**
     * Returns an existing data source.
     *
     * @throws NotFoundException when the data source does not exist
     * @throws PermissionDeniedException when the caller may not see it
     */
    public DataSource getDataSource(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("GetDataSource", variables);
        return switch (response.get("dataSource", DataSourceResult.class)) {
            case DataSource ds -> ds;
            case PermissionDeniedError e -> throw new PermissionDeniedException("dataSource", e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        };
    }

    /**
     * Gets the masking information of a data source.
     *
     * @return the masking metadata, or {@code null} when the data source has none
     * @throws NotFoundException when the data source does not exist
     * @throws PermissionDeniedException when the caller may not see it
     */
    public MaskingMetadata getMaskingMetadata(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("DataSourceMaskInformation", variables);
        return switch (response.get("dataSource", DataSourceResult.class)) {
            case DataSource ds -> ds.getMaskingMetadata();
            case PermissionDeniedError e -> throw new PermissionDeniedException("dataSource", e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        };
    }

    /**
     * Returns the first and last usage timestamps of a data source, as the {@code usageFirstUsed} and
     * {@code usageLastUsed} of the returned data source.
     *
     * @throws NotFoundException when the data source does not exist
     * @throws PermissionDeniedException when the caller may not see it
     * @throws InvalidInputException when the server rejects the request
     */
    public DataSource getUsageMetadata(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("dataSourceId", id);
        var response = client.execute("DataSourceUsageMetadata", variables);
        return switch (response.get("dataSource", DataSourceResult.class)) {
            case DataSource ds -> ds;
            case PermissionDeniedError e -> throw new PermissionDeniedException("dataSource", e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        };
    }

    /**
     * Lists all data sources, in the default order and without a filter.
     *
     * @see #listDataSources(DataSourceListOptions)
     */
    public Stream<DataSource> listDataSources() {
        return listDataSources(new DataSourceListOptions());
    }

    /**
     * Lists data sources. Pages are loaded lazily as the stream is consumed, and a failure to load a
     * page is thrown from the stream's terminal operation. The order, filter and search come from the
     * options.
     *
     * @param options the list options, or {@code null} for none
     * @throws PermissionDeniedException when the caller may not list data sources
     * @throws InvalidInputException when the server rejects the filter
     */
    public Stream<DataSource> listDataSources(DataSourceListOptions options) {
        var effective = options == null ? new DataSourceListOptions() : options;
        var filter = effective.listFilter();
        var order = effective.getOrder();

        return Pagination.stream(
                cursor -> {
                    var variables = new HashMap<String, Object>();
                    variables.put("after", cursor);
                    variables.put("limit", PAGE_SIZE);
                    variables.put("filter", filter);
                    variables.put("order", order.isEmpty() ? null : order);
                    var response = client.execute("ListDataSources", variables);
                    return switch (response.get("dataSources", DataSourceConnectionResult.class)) {
                        case DataSourceConnection connection ->
                            new Pagination.Page<>(
                                    connection.getPageInfo() != null
                                            && Boolean.TRUE.equals(
                                                    connection.getPageInfo().getHasNextPage()),
                                    connection.getEdges());
                        case PermissionDeniedError e ->
                            throw new PermissionDeniedException("listDataSources", e.getMessage());
                        case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
                        case Object other -> throw new UnexpectedResponseException(other);
                        case null -> throw new UnexpectedResponseException(null);
                    };
                },
                edge -> new Pagination.Item<>(edge.getCursor(), edge.getNode()));
    }

    /**
     * Sets the metadata of a data source.
     *
     * @return the updated data source
     * @throws NotFoundException when the data source does not exist
     * @throws PermissionDeniedException when the caller may not change it
     */
    public DataSource setDataSourceMetadata(String id, DataSourceMetaDataInput metadata) {
        var variables = new HashMap<String, Object>();
        variables.put("dsID", id);
        variables.put("input", metadata);
        var response = client.execute("SetDataSourceMetadata", variables);
        return switch (response.get("setDataSourceMetaData", DataSourceResult.class)) {
            case DataSource ds -> ds;
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e ->
                throw new PermissionDeniedException("setDataSourceMetadata", e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        };
    }

    /**
     * JSON-encodes each non-null value into a string so the backend receives {@code "true"}, {@code
     * "42"} or {@code "{...}"} instead of a raw value. Null values stay null.
     *
     * @throws ClientException when a value cannot be encoded
     */
    static SyncParameterValuesInput marshalSyncParameterValues(SyncParameterValuesInput input) {
        var values = new ArrayList<SyncParameterValueInput>();
        for (SyncParameterValueInput v :
                input.getValues() == null ? List.<SyncParameterValueInput>of() : input.getValues()) {
            if (v.getValue() == null) {
                values.add(v);
                continue;
            }
            try {
                values.add(new SyncParameterValueInput(v.getPath(), Json.MAPPER.writeValueAsString(v.getValue())));
            } catch (JsonProcessingException e) {
                throw new ClientException(new IllegalArgumentException(
                        "failed to marshal value for path \"%s\": %s".formatted(v.getPath(), e.getMessage()), e));
            }
        }
        return new SyncParameterValuesInput(input.getDataSourceId(), values);
    }

    /**
     * Manually triggers an agent synchronization for a data source.
     *
     * @return the updated data source
     * @throws NotFoundException when the data source does not exist
     * @throws PermissionDeniedException when the caller may not trigger the sync
     * @throws InvalidInputException when the server rejects the request
     */
    public DataSource triggerDataSourceAgentSync(DataSourceSyncRequest request) {
        var variables = new HashMap<String, Object>();
        variables.put("request", request);
        var response = client.execute("TriggerDataSourceAgentSync", variables);
        return switch (response.get("triggerDataSourceAgentSync", DataSourceResult.class)) {
            case DataSource ds -> ds;
            case NotFoundError e ->
                throw new NotFoundException(request.getDataSourceId(), NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e ->
                throw new PermissionDeniedException("triggerDataSourceAgentSync", e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        };
    }

    /**
     * Sets sync configuration parameter values for a data source. Each value's path identifies the
     * configuration key. A value can be any JSON-serializable object (boolean, number, string, map,
     * and so on); a {@code null} value removes the parameter.
     *
     * @return the updated data source
     * @throws ClientException when a value cannot be JSON-encoded
     * @throws NotFoundException when the data source does not exist
     * @throws PermissionDeniedException when the caller may not change it
     * @throws InvalidInputException when the server rejects the values
     */
    public DataSource setSyncConfigurationParameterValues(SyncParameterValuesInput input) {
        var marshaled = marshalSyncParameterValues(input);
        var variables = new HashMap<String, Object>();
        variables.put("input", marshaled);
        var response = client.execute("SetSyncConfigurationParameterValues", variables);
        return switch (response.get("setSyncConfigurationParameterValues", DataSourceResult.class)) {
            case DataSource ds -> ds;
            case NotFoundError e ->
                throw new NotFoundException(input.getDataSourceId(), NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e ->
                throw new PermissionDeniedException("setSyncConfigurationParameterValues", e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        };
    }
}
