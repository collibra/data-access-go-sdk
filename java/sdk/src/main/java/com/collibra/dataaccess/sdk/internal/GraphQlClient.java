package com.collibra.dataaccess.sdk.internal;

import java.util.Map;

/** Executes the SDK's named GraphQL operations. */
public interface GraphQlClient {
    /**
     * Executes an operation.
     *
     * @param operationName the name of an operation in the {@link OperationRegistry}
     * @param variables the operation variables; {@code null} values are omitted
     * @throws com.collibra.dataaccess.sdk.exception.ClientException on transport or GraphQL errors
     */
    GraphQlResponse execute(String operationName, Map<String, Object> variables);
}
