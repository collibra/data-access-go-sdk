package com.collibra.dataaccess.sdk.exception;

/** An object with the same identity already exists. */
public class AlreadyExistsException extends DataAccessException {
    private static final long serialVersionUID = 1L;

    private final String type;
    private final String serverMessage;

    public AlreadyExistsException(String type, String serverMessage) {
        super("\"%s\" already exists: %s".formatted(type, serverMessage));
        this.type = type;
        this.serverMessage = serverMessage;
    }

    public String getType() {
        return type;
    }

    public String getServerMessage() {
        return serverMessage;
    }
}
