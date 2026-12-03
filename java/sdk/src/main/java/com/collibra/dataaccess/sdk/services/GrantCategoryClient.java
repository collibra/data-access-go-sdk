package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;
import java.util.List;
import java.util.Objects;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.types.DeleteGrantCategory;
import com.collibra.dataaccess.sdk.types.DeleteGrantCategoryResult;
import com.collibra.dataaccess.sdk.types.GrantCategory;
import com.collibra.dataaccess.sdk.types.GrantCategoryInput;
import com.collibra.dataaccess.sdk.types.GrantCategoryResult;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;

/** Operations on grant categories. */
public class GrantCategoryClient {
    private static final String NOT_FOUND_TYPE = "NotFoundError";

    private final GraphQlClient client;

    /** Creates the client. */
    public GrantCategoryClient(GraphQlClient client) {
        this.client = client;
    }

    /**
     * Creates a grant category.
     *
     * @return the newly created grant category
     * @throws PermissionDeniedException when the caller may not create grant categories
     * @throws NotFoundException when the server reports a not-found error
     * @throws InvalidInputException when the input is rejected
     * @throws UnexpectedResponseException on an unknown result type
     */
    public GrantCategory createGrantCategory(GrantCategoryInput category) {
        var variables = new HashMap<String, Object>();
        variables.put("input", category);
        var response = client.execute("CreateGrantCategory", variables);
        return switch (response.get("createGrantCategory", GrantCategoryResult.class)) {
            case GrantCategory gc -> gc;
            case PermissionDeniedError e -> throw new PermissionDeniedException("createGrantCategory", e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Updates an existing grant category.
     *
     * @param id the id of the grant category
     * @return the updated grant category
     * @throws PermissionDeniedException when the caller may not update the grant category
     * @throws NotFoundException when no grant category has the id
     * @throws InvalidInputException when the input is rejected
     * @throws UnexpectedResponseException on an unknown result type
     */
    public GrantCategory updateGrantCategory(String id, GrantCategoryInput category) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        variables.put("input", category);
        var response = client.execute("UpdateGrantCategory", variables);
        return switch (response.get("updateGrantCategory", GrantCategoryResult.class)) {
            case GrantCategory gc -> gc;
            case PermissionDeniedError e -> throw new PermissionDeniedException("updateGrantCategory", e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Deletes a grant category.
     *
     * @param id the id of the grant category
     * @throws ClientException when the server reports that the deletion did not succeed
     * @throws PermissionDeniedException when the caller may not delete the grant category
     * @throws NotFoundException when no grant category has the id
     * @throws InvalidInputException when the input is rejected
     * @throws UnexpectedResponseException on an unknown result type
     */
    public void deleteGrantCategory(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("DeleteGrantCategory", variables);
        switch (response.get("deleteGrantCategory", DeleteGrantCategoryResult.class)) {
            case DeleteGrantCategory result -> {
                if (!result.getSuccess()) {
                    throw new ClientException("deleteGrantCategory failed");
                }
            }
            case PermissionDeniedError e -> throw new PermissionDeniedException("deleteGrantCategory", e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        }
    }

    /**
     * Retrieves a grant category.
     *
     * @param id the id of the grant category
     * @return the grant category
     * @throws PermissionDeniedException when the caller may not read the grant category
     * @throws NotFoundException when no grant category has the id
     * @throws InvalidInputException when the input is rejected
     * @throws UnexpectedResponseException on an unknown result type
     */
    public GrantCategory getGrantCategory(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("GetGrantCategory", variables);
        return switch (response.get("grantCategory", GrantCategoryResult.class)) {
            case GrantCategory gc -> gc;
            case PermissionDeniedError e -> throw new PermissionDeniedException("getGrantCategory", e.getMessage());
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /**
     * Retrieves all grant categories.
     *
     * @return the grant categories; empty when there are none
     */
    public List<GrantCategory> listGrantCategories() {
        var response = client.execute("ListGrantCategories", new HashMap<>());
        List<GrantCategory> categories =
                response.get("grantCategories", new com.fasterxml.jackson.core.type.TypeReference<>() {});
        if (categories == null) {
            return List.of();
        }
        return categories.stream().filter(Objects::nonNull).toList();
    }
}
