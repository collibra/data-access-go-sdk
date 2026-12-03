package com.collibra.dataaccess.sdk.exception;

/** The request could not be completed: a transport failure or a GraphQL-level error. */
public class ClientException extends DataAccessException {
    private static final long serialVersionUID = 1L;

    public ClientException(Throwable cause) {
        super("client error: " + cause.getMessage(), cause);
    }

    public ClientException(String message) {
        super("client error: " + message);
    }
}
