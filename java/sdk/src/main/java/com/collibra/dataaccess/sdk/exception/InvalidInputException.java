package com.collibra.dataaccess.sdk.exception;

/** The server rejected the input. */
public class InvalidInputException extends DataAccessException {
    private static final long serialVersionUID = 1L;

    private final String serverMessage;

    public InvalidInputException(String serverMessage) {
        super("invalid input: " + serverMessage);
        this.serverMessage = serverMessage;
    }

    public String getServerMessage() {
        return serverMessage;
    }
}
