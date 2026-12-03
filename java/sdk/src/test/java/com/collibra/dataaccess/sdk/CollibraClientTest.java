package com.collibra.dataaccess.sdk;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.post;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.DataAccessException;

class CollibraClientTest {
    @Test
    void appendsApiPathOnce() {
        assertThat(CollibraClient.graphQlUri("https://x.example.com"))
                .hasToString("https://x.example.com/dataAccess/query");
        assertThat(CollibraClient.graphQlUri("https://x.example.com/"))
                .hasToString("https://x.example.com/dataAccess/query");
        assertThat(CollibraClient.graphQlUri("https://x.example.com/dataAccess"))
                .hasToString("https://x.example.com/dataAccess/query");
        assertThat(CollibraClient.graphQlUri("https://x.example.com/dataAccess/"))
                .hasToString("https://x.example.com/dataAccess/query");
    }

    @Test
    void rejectsBadUrls() {
        assertThatThrownBy(() -> CollibraClient.builder("").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("url must not be empty");
        assertThatThrownBy(() -> CollibraClient.builder("not a url").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CollibraClient.builder("ftp://x.example.com").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> CollibraClient.builder("/relative").build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void servicesAreSingletons() {
        try (CollibraClient client =
                CollibraClient.builder("https://x.example.com").build()) {
            assertThat(client.site()).isSameAs(client.site());
            assertThat(client.user()).isSameAs(client.user());
        }
    }

    /** {@code TestMissingHost}. */
    @Test
    void rejectsUrlWithoutHost() {
        assertThatThrownBy(() -> CollibraClient.builder("http://").build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** {@code TestDataAccessPathAppended}: the /dataAccess/ segment is added when it is missing. */
    @Test
    void dataAccessPathIsAppended() {
        assertThat(requestPathFor("")).isEqualTo("/dataAccess/query");
    }

    /** {@code TestDataAccessPathNotDoubledWithTrailingSlash}. */
    @Test
    void dataAccessPathIsNotDoubledWithTrailingSlash() {
        assertThat(requestPathFor("/dataAccess/")).isEqualTo("/dataAccess/query");
    }

    /** {@code TestDataAccessPathNotDoubledWithoutTrailingSlash}. */
    @Test
    void dataAccessPathIsNotDoubledWithoutTrailingSlash() {
        assertThat(requestPathFor("/dataAccess")).isEqualTo("/dataAccess/query");
    }

    /** Sends a real request to a stub server and returns the path it arrived on. */
    private static String requestPathFor(String suffix) {
        var server = TestServers.start();
        server.start();
        try {
            server.stubFor(post(anyUrl())
                    .willReturn(aResponse()
                            .withHeader("Content-Type", "application/json")
                            .withBody("{\"errors\":[{\"message\":\"test server\"}]}")));
            try (CollibraClient client = CollibraClient.builder(TestServers.url(server) + suffix)
                    .retryMax(0)
                    .requestTimeout(java.time.Duration.ofSeconds(20))
                    .build()) {
                try {
                    client.user().getCurrentUser();
                } catch (DataAccessException ignored) {
                    // The server answers with an error; only the request path matters.
                }
            }
            return server.getAllServeEvents().get(0).getRequest().getUrl();
        } finally {
            server.stop();
        }
    }
}
