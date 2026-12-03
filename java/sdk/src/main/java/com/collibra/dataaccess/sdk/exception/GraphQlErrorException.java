package com.collibra.dataaccess.sdk.exception;

import java.util.List;
import java.util.Map;

/** The server answered with GraphQL errors. */
public class GraphQlErrorException extends ClientException {
    private static final long serialVersionUID = 1L;

    private final transient List<GraphQlError> errors;

    /** One entry of the response's {@code errors} array. */
    public record GraphQlError(String message, Map<String, Object> extensions) {
        public GraphQlError {
            extensions = extensions == null ? Map.of() : Map.copyOf(extensions);
        }
    }

    public GraphQlErrorException(List<GraphQlError> errors) {
        super(String.join("\n", errors.stream().map(GraphQlError::message).toList()));
        this.errors = List.copyOf(errors);
    }

    /** The errors, in the order the server reported them. */
    public List<GraphQlError> getErrors() {
        return errors;
    }
}
