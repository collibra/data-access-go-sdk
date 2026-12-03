package com.collibra.dataaccess.sdk.exception;

/** A value had a type the SDK does not know. */
public class UnknownTypeException extends DataAccessException {
    private static final long serialVersionUID = 1L;

    public UnknownTypeException(String message) {
        super("unknown type: " + message);
    }
}
