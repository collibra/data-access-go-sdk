package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.types.AccessRequest;
import com.collibra.dataaccess.sdk.types.AccessRequestInput;
import com.collibra.dataaccess.sdk.types.AccessRequestResult;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;

/** Operations on access requests. */
public class AccessRequestClient {
    private final GraphQlClient client;

    /** Creates the client. */
    public AccessRequestClient(GraphQlClient client) {
        this.client = client;
    }

    /**
     * Creates a new access request.
     *
     * @param input the access request to create
     * @return the created access request
     * @throws PermissionDeniedException when the caller may not create access requests
     * @throws NotFoundException when an object referenced by the input does not exist
     * @throws InvalidInputException when the input is rejected
     */
    public AccessRequest createAccessRequest(AccessRequestInput input) {
        var variables = new HashMap<String, Object>();
        variables.put("input", input);
        var response = client.execute("CreateAccessRequest", variables);
        return switch (response.get("createAccessRequest", AccessRequestResult.class)) {
            case AccessRequest request -> request;
            case PermissionDeniedError e -> throw new PermissionDeniedException("createAccessRequest", e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", "NotFoundError", e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }
}
