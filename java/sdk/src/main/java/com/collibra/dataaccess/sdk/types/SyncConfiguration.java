package com.collibra.dataaccess.sdk.types;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

/**
 * The {@code SyncConfiguration} scalar: a configuration map that travels as a YAML document inside
 * a JSON string.
 */
@JsonSerialize(using = SyncConfiguration.Serializer.class)
@JsonDeserialize(using = SyncConfiguration.Deserializer.class)
public final class SyncConfiguration {
    private static final YAMLMapper YAML = new YAMLMapper();

    private final Map<String, Object> values;

    private SyncConfiguration(Map<String, Object> values) {
        this.values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }

    /** Wraps a configuration map. */
    public static SyncConfiguration of(Map<String, Object> values) {
        return new SyncConfiguration(Objects.requireNonNull(values));
    }

    /** Parses a YAML document; a blank document is an empty configuration. */
    public static SyncConfiguration fromYaml(String yaml) {
        if (yaml == null || yaml.isBlank()) {
            return new SyncConfiguration(Map.of());
        }
        try {
            Map<String, Object> parsed = YAML.readValue(yaml, new TypeReference<>() {});
            return new SyncConfiguration(parsed == null ? Map.of() : parsed);
        } catch (IOException e) {
            throw new IllegalArgumentException("invalid sync configuration: " + e.getMessage(), e);
        }
    }

    /** The configuration as an unmodifiable map. */
    public Map<String, Object> asMap() {
        return values;
    }

    /** The configuration as a YAML document. */
    public String toYaml() {
        try {
            return YAML.writeValueAsString(values);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof SyncConfiguration that && values.equals(that.values);
    }

    @Override
    public int hashCode() {
        return values.hashCode();
    }

    @Override
    public String toString() {
        return values.toString();
    }

    /** Writes the YAML document as a JSON string. */
    static final class Serializer extends JsonSerializer<SyncConfiguration> {
        @Override
        public void serialize(SyncConfiguration value, JsonGenerator gen, SerializerProvider provider)
                throws IOException {
            gen.writeString(value.toYaml());
        }
    }

    /** Reads a JSON string holding a YAML document. */
    static final class Deserializer extends JsonDeserializer<SyncConfiguration> {
        @Override
        public SyncConfiguration deserialize(JsonParser parser, DeserializationContext context) throws IOException {
            try {
                return fromYaml(parser.getValueAsString());
            } catch (IllegalArgumentException e) {
                return (SyncConfiguration) context.handleWeirdStringValue(
                        SyncConfiguration.class, parser.getValueAsString(), "%s", e.getMessage());
            }
        }
    }
}
