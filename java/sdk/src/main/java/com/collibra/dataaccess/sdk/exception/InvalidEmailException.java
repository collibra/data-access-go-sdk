package com.collibra.dataaccess.sdk.exception;

/** The email address is not valid. */
public class InvalidEmailException extends DataAccessException {
    private static final long serialVersionUID = 1L;

    private final String email;
    private final String serverMessage;

    public InvalidEmailException(String email, String serverMessage) {
        super("invalid email address \"%s\": %s".formatted(email, serverMessage));
        this.email = email;
        this.serverMessage = serverMessage;
    }

    public String getEmail() {
        return email;
    }

    public String getServerMessage() {
        return serverMessage;
    }
}
