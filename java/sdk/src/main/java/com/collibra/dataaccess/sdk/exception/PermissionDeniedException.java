package com.collibra.dataaccess.sdk.exception;

/** The caller is not allowed to perform the operation. */
public class PermissionDeniedException extends DataAccessException {
    private static final long serialVersionUID = 1L;

    private final String operation;
    private final String serverMessage;

    public PermissionDeniedException(String operation, String serverMessage) {
        super("permission denied for %s: %s".formatted(operation, serverMessage));
        this.operation = operation;
        this.serverMessage = serverMessage;
    }

    public String getOperation() {
        return operation;
    }

    public String getServerMessage() {
        return serverMessage;
    }
}
