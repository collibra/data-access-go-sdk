package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.UUID;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.types.ImportCommands;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;
import com.collibra.dataaccess.sdk.types.StartImportFlowInput;
import com.collibra.dataaccess.sdk.types.SubmittedCommands;
import com.collibra.dataaccess.sdk.types.SubmittedCommandsResult;
import com.collibra.dataaccess.sdk.types.Subtask;
import com.collibra.dataaccess.sdk.types.SubtaskReturnResult;
import com.collibra.dataaccess.sdk.types.SupportedCLIVersion;

/** Operations on import flows. */
public class ImporterClient {
    private static final String NOT_FOUND_TYPE = "NotFoundError";

    private final GraphQlClient client;

    /** Creates the client. */
    public ImporterClient(GraphQlClient client) {
        this.client = client;
    }

    /**
     * Starts a new import flow.
     *
     * @return the subtask running the flow
     */
    public Subtask startImportFlow(StartImportFlowInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("input", input);
        var response = client.execute("StartImportFlow", variables);
        return subtaskOrThrow(response.get("startImportFlow", SubtaskReturnResult.class), "startImportFlow", true);
    }

    /**
     * Sends a heartbeat for an import flow.
     *
     * @return the subtask running the flow
     */
    public Subtask importHeartbeat(UUID flowId) {
        var variables = new HashMap<String, Object>();
        variables.put("flowId", flowId);
        var response = client.execute("ImportHeartbeat", variables);
        return subtaskOrThrow(
                response.get("dataFetchingHeartbeat", SubtaskReturnResult.class), "importHeartbeat", false);
    }

    /** Finishes an import flow with the default options. */
    public void finishImportFlow(UUID flowId) {
        finishImportFlow(flowId, new FinishImportFlowOptions());
    }

    /** Finishes an import flow. */
    public void finishImportFlow(UUID flowId, FinishImportFlowOptions options) {
        var optionsInput = new LinkedHashMap<String, Object>();
        if (options != null && options.getSkipCleanup() != null) {
            optionsInput.put("skipCleanup", options.getSkipCleanup());
        }
        var variables = new HashMap<String, Object>();
        variables.put("flowId", flowId);
        variables.put("options", optionsInput);
        client.execute("FinishImportFlow", variables);
    }

    /**
     * Submits objects to an import flow.
     *
     * @return how many commands the server accepted
     */
    public SubmittedCommands submitImportObjects(ImportCommands input) {
        var variables = new HashMap<String, Object>();
        variables.put("input", input);
        var response = client.execute("SubmitImportObjects", variables);
        return switch (response.get("submitImportObjects", SubmittedCommandsResult.class)) {
            case SubmittedCommands commands -> commands;
            case PermissionDeniedError e -> throw new PermissionDeniedException("submitImportObjects", e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /** Returns the agent versions the server supports. */
    public SupportedCLIVersion supportedAgentVersion() {
        var response = client.execute("GetSupportedAgentVersion", new HashMap<>());
        var version = response.get("supportedAgentVersion", SupportedCLIVersion.class);
        if (version == null) {
            throw new UnexpectedResponseException(null);
        }
        return version;
    }

    private static Subtask subtaskOrThrow(SubtaskReturnResult result, String operation, boolean invalidInputMapped) {
        return switch (result) {
            case Subtask subtask -> subtask;
            case PermissionDeniedError e -> throw new PermissionDeniedException(operation, e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e when invalidInputMapped -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }
}
