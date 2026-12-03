package com.collibra.dataaccess.sdk.exception;

/** The server returned a result type the SDK does not know how to handle. */
public class UnexpectedResponseException extends DataAccessException {
    private static final long serialVersionUID = 1L;

    public UnexpectedResponseException(Object response) {
        super(describe("unexpected response type", response));
    }

    private UnexpectedResponseException(String message) {
        super(message);
    }

    /**
     * Creates the exception with the wording the Go SDK's user service uses: {@code unexpected result
     * type}.
     */
    public static UnexpectedResponseException unexpectedResultType(Object result) {
        return new UnexpectedResponseException(describe("unexpected result type", result));
    }

    private static String describe(String prefix, Object value) {
        return prefix + ": " + (value == null ? "null" : value.getClass().getName());
    }
}
