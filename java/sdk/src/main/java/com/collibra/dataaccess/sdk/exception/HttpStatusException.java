package com.collibra.dataaccess.sdk.exception;

/** The server answered with an HTTP status that is not a success. */
public class HttpStatusException extends ClientException {
    private static final long serialVersionUID = 1L;

    private final int statusCode;

    public HttpStatusException(int statusCode, String message) {
        super(message);
        this.statusCode = statusCode;
    }

    /** The HTTP status code of the response. */
    public int getStatusCode() {
        return statusCode;
    }
}
