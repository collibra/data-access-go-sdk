package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.internal.Json;
import com.collibra.dataaccess.sdk.types.OAuthAuthorizationParameterInput;
import com.collibra.dataaccess.sdk.types.OAuthDefinitionInput;
import com.collibra.dataaccess.sdk.types.ParameterDefinitionInput;
import com.collibra.dataaccess.sdk.types.ParameterType;
import com.collibra.dataaccess.sdk.types.RootParameterDefinitionInput;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;

/** JSON rendering of {@link RootParameterDefinitionInput}, ported from the Go site marshal test. */
class SiteMarshalTest {
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    /** Go {@code TestRootParameterDefinitionInput_omitsOauthWhenUnset}. */
    @Test
    void rootParameterDefinitionInputOmitsOauthWhenUnset() throws JsonProcessingException {
        var definition = RootParameterDefinitionInput.newBuilder()
                .connection(List.of(ParameterDefinitionInput.newBuilder()
                        .key("host")
                        .displayName("Host")
                        .type(ParameterType.Parameter)
                        .build()))
                .build();

        String encoded = Json.MAPPER.writeValueAsString(definition);

        Map<String, Object> decoded = Json.MAPPER.readValue(encoded, MAP_TYPE);
        assertThat(decoded.get("connection"))
                .asInstanceOf(InstanceOfAssertFactories.LIST)
                .hasSize(1);
        assertThat(decoded).doesNotContainKey("oauth");
    }

    /** Go {@code TestRootParameterDefinitionInput_marshalsOauthDefinition}. */
    @Test
    void rootParameterDefinitionInputMarshalsOauthDefinition() throws JsonProcessingException {
        var definition = RootParameterDefinitionInput.newBuilder()
                .oauth(OAuthDefinitionInput.newBuilder()
                        .authorizationUrl("https://login.example.com/{tenant}/authorize")
                        .tokenUrl("https://login.example.com/{tenant}/token")
                        .scopes(List.of("offline_access"))
                        .authorizationParameters(List.of(OAuthAuthorizationParameterInput.newBuilder()
                                .key("prompt")
                                .value("select_account")
                                .build()))
                        .clientParameters(List.of(ParameterDefinitionInput.newBuilder()
                                .key("tenant")
                                .type(ParameterType.Parameter)
                                .build()))
                        .accessTokenParameter("access-token")
                        .build())
                .build();

        String encoded = Json.MAPPER.writeValueAsString(definition);

        @SuppressWarnings("unchecked")
        Map<String, Object> oauth =
                (Map<String, Object>) Json.MAPPER.readValue(encoded, MAP_TYPE).get("oauth");
        assertThat(oauth.get("authorizationUrl")).isEqualTo("https://login.example.com/{tenant}/authorize");
        assertThat(oauth.get("tokenUrl")).isEqualTo("https://login.example.com/{tenant}/token");
        assertThat(oauth.get("scopes")).isEqualTo(List.of("offline_access"));
        assertThat(oauth.get("authorizationParameters"))
                .isEqualTo(List.of(Map.of("key", "prompt", "value", "select_account")));
        assertThat(oauth.get("accessTokenParameter")).isEqualTo("access-token");
        assertThat(oauth.get("clientParameters"))
                .asInstanceOf(InstanceOfAssertFactories.LIST)
                .hasSize(1);
    }
}
