package com.collibra.dataaccess.sdk.types;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.internal.Json;
import com.fasterxml.jackson.core.JsonProcessingException;

class SyncConfigurationTest {
    @Test
    void readsYamlFromAJsonString() throws JsonProcessingException {
        SyncConfiguration config =
                Json.MAPPER.readValue("\"key: value\\nnested:\\n  another: 123\\n\"", SyncConfiguration.class);

        assertThat(config.asMap()).containsEntry("key", "value").containsEntry("nested", Map.of("another", 123));
    }

    @Test
    void blankDocumentIsEmpty() throws JsonProcessingException {
        assertThat(Json.MAPPER.readValue("\"\"", SyncConfiguration.class).asMap())
                .isEmpty();
    }

    @Test
    void roundTrips() throws JsonProcessingException {
        SyncConfiguration config = SyncConfiguration.of(Map.of("a", 1, "b", Map.of("c", "d")));

        String json = Json.MAPPER.writeValueAsString(config);

        assertThat(Json.MAPPER.readValue(json, SyncConfiguration.class)).isEqualTo(config);
    }
}
