package com.collibra.dataaccess.sdk.internal;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;

/** The {@code data} of a successful GraphQL response. */
public final class GraphQlResponse {
    private final JsonNode data;

    public GraphQlResponse(JsonNode data) {
        this.data = data;
    }

    /** The raw {@code data} object. */
    public JsonNode data() {
        return data;
    }

    /** Reads a top-level field as {@code type}; {@code null} when absent or null. */
    public <T> T get(String field, Class<T> type) {
        JsonNode node = data.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        try {
            return Json.MAPPER.treeToValue(node, type);
        } catch (JsonProcessingException e) {
            throw new ClientException(e);
        }
    }

    /** Reads a top-level field as a generic {@code type}; {@code null} when absent or null. */
    public <T> T get(String field, TypeReference<T> type) {
        JsonNode node = data.get(field);
        if (node == null || node.isNull()) {
            return null;
        }
        try {
            return Json.MAPPER.readerFor(type).readValue(node);
        } catch (java.io.IOException e) {
            throw new ClientException(e);
        }
    }
}
