package com.collibra.dataaccess.sdk.services;

import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.HttpStatusException;
import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.internal.Pagination;
import com.collibra.dataaccess.sdk.types.ExportAccessControl;
import com.collibra.dataaccess.sdk.types.ExportAccessControls;
import com.collibra.dataaccess.sdk.types.ExportAccessControlsResult;
import com.collibra.dataaccess.sdk.types.ExportColumnMask;
import com.collibra.dataaccess.sdk.types.ExportRowFilter;
import com.collibra.dataaccess.sdk.types.ExportedItem;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;
import com.collibra.dataaccess.sdk.types.StartExportFlow;
import com.collibra.dataaccess.sdk.types.StartExportFlowResult;

/** Operations on export flows. */
public class ExporterClient {
    private static final int DEFAULT_FETCH_EXPORT_ACCESS_CONTROLS_LIMIT = 10;
    private static final String NOT_FOUND_TYPE = "NotFoundError";

    private final GraphQlClient client;

    /** Creates the client. */
    public ExporterClient(GraphQlClient client) {
        this.client = client;
    }

    /** Starts a new export flow with the default options. */
    public StartExportFlow startExportFlow(UUID flowId) {
        return startExportFlow(flowId, new ExportOptions());
    }

    /**
     * Starts a new export flow.
     *
     * @return the started flow
     */
    public StartExportFlow startExportFlow(UUID flowId, ExportOptions options) {
        ExportOptions effective = options == null ? new ExportOptions() : options;
        // The options are sent as a map so that fields newer than the generated input type (such as
        // diffExportActions) can be set.
        var optionsInput = new LinkedHashMap<String, Object>();
        optionsInput.put("onlyOutOfSync", effective.isOnlyOutOfSync());
        if (!effective.getSupportsDiffActionsOnExport().isEmpty()) {
            optionsInput.put("diffExportActions", effective.getSupportsDiffActionsOnExport());
        }
        var variables = new HashMap<String, Object>();
        variables.put("flowId", flowId);
        variables.put("options", optionsInput);

        var response = client.execute("TriggerExportFlow", variables);
        return switch (response.get("startExportFlow", StartExportFlowResult.class)) {
            case StartExportFlow flow -> flow;
            case PermissionDeniedError e -> throw new PermissionDeniedException("startExportFlow", e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Finishes an export flow.
     *
     * @param startTime the time the export started
     * @return whether the server finished the flow
     */
    public boolean finishExportFlow(UUID flowId, Instant startTime) {
        var variables = new HashMap<String, Object>();
        variables.put("flowId", flowId);
        variables.put("startTime", startTime);
        var response = client.execute("FinalizeExportFlow", variables);
        return response.data().path("finishExportFlow").asBoolean(false);
    }

    /** Streams the access controls exported in the given flow, from the beginning. */
    public Stream<ExportedItem> fetchExportAccessControls(UUID flowId) {
        return fetchExportAccessControls(flowId, new FetchExportAccessControlsOptions());
    }

    /**
     * Streams the access controls, column masks and row filters exported in the given flow. Pages are
     * loaded lazily; a page that the server answers with HTTP 408 is retried with half the page size.
     * Errors surface from the stream's terminal operation.
     */
    public Stream<ExportedItem> fetchExportAccessControls(UUID flowId, FetchExportAccessControlsOptions options) {
        FetchExportAccessControlsOptions effective = options == null ? new FetchExportAccessControlsOptions() : options;
        // Mutable paging state, owned by this stream.
        int[] after = {effective.getStartSequenceId()};
        int[] limit = {DEFAULT_FETCH_EXPORT_ACCESS_CONTROLS_LIMIT};

        return Pagination.<ExportedItem, ExportedItem>stream(
                cursor -> {
                    ExportAccessControls controls;
                    while (true) {
                        var variables = new HashMap<String, Object>();
                        variables.put("flowId", flowId);
                        variables.put("after", after[0]);
                        variables.put("limit", limit[0]);
                        try {
                            controls = controlsOrThrow(client.execute("FetchExportAccessControls", variables)
                                    .get("fetchExportAccessControls", ExportAccessControlsResult.class));
                            break;
                        } catch (ClientException e) {
                            if (isRequestTimeout(e) && limit[0] > 1) {
                                limit[0] /= 2;
                                continue;
                            }
                            throw e;
                        }
                    }
                    // The page succeeded; reset the page size for the next page.
                    limit[0] = DEFAULT_FETCH_EXPORT_ACCESS_CONTROLS_LIMIT;
                    after[0] = controls.getLastSequenceId();

                    List<ExportedItem> items =
                            controls.getAccessControls() == null ? List.of() : controls.getAccessControls();
                    boolean reachedLast = effective.getLastSequenceId() != null
                            && effective.getLastSequenceId() == controls.getLastSequenceId();
                    return new Pagination.Page<>(!reachedLast, items);
                },
                item -> {
                    if (item instanceof ExportAccessControl
                            || item instanceof ExportColumnMask
                            || item instanceof ExportRowFilter) {
                        return new Pagination.Item<>(null, item);
                    }
                    throw new UnexpectedResponseException(item);
                });
    }

    private static ExportAccessControls controlsOrThrow(ExportAccessControlsResult result) {
        return switch (result) {
            case ExportAccessControls controls -> controls;
            case PermissionDeniedError e ->
                throw new PermissionDeniedException("fetchExportAccessControls", e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /** Reports whether the failure is an HTTP 408 Request Timeout. */
    private static boolean isRequestTimeout(ClientException e) {
        return e instanceof HttpStatusException http && http.getStatusCode() == 408;
    }
}
