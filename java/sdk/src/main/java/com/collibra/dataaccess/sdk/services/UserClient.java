package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;
import java.util.stream.Stream;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.internal.Pagination;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;
import com.collibra.dataaccess.sdk.types.User;
import com.collibra.dataaccess.sdk.types.UserConnection;
import com.collibra.dataaccess.sdk.types.UserConnectionResult;
import com.collibra.dataaccess.sdk.types.UserEdge;
import com.collibra.dataaccess.sdk.types.UserInput;
import com.collibra.dataaccess.sdk.types.UserResult;

/** Operations on users. */
public class UserClient {
    private static final String NOT_FOUND_TYPE = "NotFoundError";
    private static final int MAX_PAGE_SIZE = 25;

    private final GraphQlClient client;

    /** Creates the client. */
    public UserClient(GraphQlClient client) {
        this.client = client;
    }

    /** Returns the user the client is authenticated as. */
    public User getCurrentUser() {
        return client.execute("CurrentUser", new HashMap<>()).get("currentUser", User.class);
    }

    /**
     * Returns the user with the given id.
     *
     * @throws NotFoundException when there is no such user
     * @throws PermissionDeniedException when the caller may not read the user
     * @throws InvalidInputException when the id is rejected
     * @throws UnexpectedResponseException on an unknown result type
     */
    public User getUser(String id) {
        var variables = new HashMap<String, Object>();
        variables.put("id", id);
        var response = client.execute("GetUser", variables);
        return switch (response.get("user", UserResult.class)) {
            case User user -> user;
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e -> throw new PermissionDeniedException("getUser", e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case null -> throw UnexpectedResponseException.unexpectedResultType(null);
            case Object other -> throw UnexpectedResponseException.unexpectedResultType(other);
        };
    }

    /**
     * Returns the user with the given email address.
     *
     * @throws NotFoundException when there is no such user (including a {@code null} server result)
     * @throws PermissionDeniedException when the caller may not read the user
     * @throws UnexpectedResponseException on an unknown result type
     */
    public User getUserByEmail(String email) {
        var variables = new HashMap<String, Object>();
        variables.put("email", email);
        var response = client.execute("GetUserByEmail", variables);
        return switch (response.get("userByEmail", UserResult.class)) {
            case null -> throw new NotFoundException(email, "user", "No user found for the given email address.");
            case User user -> user;
            case NotFoundError e -> throw new NotFoundException(email, NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e -> throw new PermissionDeniedException("getUserByEmail", e.getMessage());
            case Object other -> throw UnexpectedResponseException.unexpectedResultType(other);
        };
    }

    /**
     * Creates a user.
     *
     * @return the created user
     * @throws PermissionDeniedException when the caller may not create users
     * @throws NotFoundException when the server reports a not-found error
     * @throws UnexpectedResponseException on an unknown result type
     */
    public User createUser(UserInput userInput) {
        var variables = new HashMap<String, Object>();
        variables.put("input", userInput);
        var response = client.execute("CreateUser", variables);
        return switch (response.get("createUser", UserResult.class)) {
            case User user -> user;
            case PermissionDeniedError e -> throw new PermissionDeniedException("createUser", e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case null -> throw UnexpectedResponseException.unexpectedResultType(null);
            case Object other -> throw UnexpectedResponseException.unexpectedResultType(other);
        };
    }

    /**
     * Updates a user.
     *
     * @return the updated user
     * @throws NotFoundException when there is no such user
     * @throws PermissionDeniedException when the caller may not update the user
     * @throws UnexpectedResponseException on an unknown result type
     */
    public User updateUser(String id, UserInput userInput) {
        var variables = new HashMap<String, Object>();
        variables.put("uId", id);
        variables.put("input", userInput);
        var response = client.execute("UpdateUser", variables);
        return switch (response.get("updateUser", UserResult.class)) {
            case User user -> user;
            case NotFoundError e -> throw new NotFoundException(id, NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e -> throw new PermissionDeniedException("updateUser", e.getMessage());
            case null -> throw UnexpectedResponseException.unexpectedResultType(null);
            case Object other -> throw UnexpectedResponseException.unexpectedResultType(other);
        };
    }

    /** Lists all users, in server order. See {@link #listUsers(UserListOptions)}. */
    public Stream<User> listUsers() {
        return listUsers(UserListOptions.create());
    }

    /**
     * Lists users, loading pages lazily. Errors surface from the stream's terminal operation as
     * {@link InvalidInputException}, {@link NotFoundException}, {@link PermissionDeniedException} or
     * {@link UnexpectedResponseException}.
     *
     * @param options the order and filter of the listing
     */
    public Stream<User> listUsers(UserListOptions options) {
        return Pagination.stream(cursor -> loadPage(cursor, options), UserClient::toItem);
    }

    private Pagination.Page<UserEdge> loadPage(String cursor, UserListOptions options) {
        var variables = new HashMap<String, Object>();
        variables.put("after", cursor);
        variables.put("limit", MAX_PAGE_SIZE);
        variables.put("filter", options.getFilter());
        variables.put("order", options.getOrder().isEmpty() ? null : options.getOrder());
        var response = client.execute("ListUsers", variables);
        return switch (response.get("users", UserConnectionResult.class)) {
            case UserConnection c ->
                new Pagination.Page<>(
                        c.getPageInfo() != null
                                && Boolean.TRUE.equals(c.getPageInfo().getHasNextPage()),
                        c.getEdges());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case NotFoundError e -> throw new NotFoundException("", NOT_FOUND_TYPE, e.getMessage());
            case PermissionDeniedError e -> throw new PermissionDeniedException("listUsers", e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    private static Pagination.Item<User> toItem(UserEdge edge) {
        return new Pagination.Item<>(edge.getCursor(), edge.getNode());
    }
}
