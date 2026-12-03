package com.collibra.dataaccess.sdk.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.absent;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.matching;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import java.net.http.HttpClient;
import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.TestServers;
import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.DataAccessException;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.stubbing.Scenario;

/**
 * Mirrors internal/client_test.go and internal/auth_test.go: authentication, the SDK headers and
 * the retry behaviour of the HTTP transport.
 */
class HttpTransportTest {
    private static final String ENDPOINT = "/dataAccess/query";
    private WireMockServer server;

    @BeforeEach
    void start() {
        server = TestServers.start();
        server.start();
        server.stubFor(
                post(urlEqualTo(ENDPOINT)).willReturn(aResponse().withBody("{\"data\":{\"currentUser\":null}}")));
    }

    @AfterEach
    void stop() {
        server.stop();
    }

    private CollibraClient.Builder builder() {
        return CollibraClient.builder(TestServers.url(server))
                .retryMax(0)
                .requestTimeout(Duration.ofSeconds(20))
                .retryWaitMin(Duration.ofMillis(1))
                .retryWaitMax(Duration.ofMillis(10));
    }

    /** Any request will do; the answer is irrelevant to these tests. */
    private static void sendRequest(CollibraClient client) {
        try {
            client.user().getCurrentUser();
        } catch (DataAccessException ignored) {
            // The stub answers with no user; only the request matters here.
        }
    }

    /** {@code TestCreateHttpClient}: a client with every transport option builds. */
    @Test
    void createHttpClient() {
        try (CollibraClient client = builder()
                .username("testuser")
                .password("testpass")
                .retryWaitMin(Duration.ofSeconds(1))
                .retryWaitMax(Duration.ofSeconds(5))
                .retryMax(3)
                .build()) {
            assertThat(client).isNotNull();
            assertThat(client.user()).isNotNull();
        }
    }

    /** {@code TestBasicAuth}. */
    @Test
    void basicAuth() {
        try (CollibraClient client =
                builder().username("testuser").password("testpass").build()) {
            sendRequest(client);
        }

        // "testuser:testpass"
        server.verify(
                1,
                postRequestedFor(urlEqualTo(ENDPOINT))
                        .withHeader("Authorization", equalTo("Basic dGVzdHVzZXI6dGVzdHBhc3M=")));
    }

    /** {@code TestNoBasicAuth}. */
    @Test
    void noBasicAuth() {
        try (CollibraClient client = builder().build()) {
            sendRequest(client);
        }

        server.verify(1, postRequestedFor(urlEqualTo(ENDPOINT)).withHeader("Authorization", absent()));
    }

    /** {@code TestBasicAuthRoundTripper_PreservesHeaders}: the SDK's own headers sit beside auth. */
    @Test
    void basicAuthPreservesHeaders() {
        try (CollibraClient client = builder().username("user").password("pass").build()) {
            sendRequest(client);
        }

        server.verify(
                1,
                postRequestedFor(urlEqualTo(ENDPOINT))
                        .withHeader("Content-Type", equalTo("application/json"))
                        .withHeader("Authorization", matching("Basic .+")));
    }

    /** {@code TestSdkHeaderTransport_RoundTrip} and {@code ..._GetVersion_Sanity}. */
    @Test
    void sdkUserAgent() {
        try (CollibraClient client =
                builder().username("testuser").password("testpass").build()) {
            sendRequest(client);
        }

        server.verify(
                1,
                postRequestedFor(urlEqualTo(ENDPOINT))
                        .withHeader("User-Agent", matching("Collibra Data Access SDK/.+")));
    }

    @Test
    void userAgentCanBeOverridden() {
        try (CollibraClient client = builder().userAgent("my-app/1.0").build()) {
            sendRequest(client);
        }

        server.verify(1, postRequestedFor(urlEqualTo(ENDPOINT)).withHeader("User-Agent", equalTo("my-app/1.0")));
    }

    /** {@code TestRetryBehavior}: two 503s, then success. */
    @Test
    void retryBehavior() {
        server.resetAll();
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .inScenario("retry")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("second"));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .inScenario("retry")
                .whenScenarioStateIs("second")
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("third"));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .inScenario("retry")
                .whenScenarioStateIs("third")
                .willReturn(aResponse().withBody("{\"data\":{\"currentUser\":null}}")));

        try (CollibraClient client = builder()
                .retryMax(3)
                .retryWaitMin(Duration.ofMillis(1))
                .retryWaitMax(Duration.ofMillis(5))
                .build()) {
            sendRequest(client);
        }

        server.verify(3, postRequestedFor(urlEqualTo(ENDPOINT)));
    }

    /** {@code WithHTTPClient}: a caller-supplied client gets no SDK auth, headers or retries. */
    @Test
    void suppliedHttpClientIsUsedAsIs() {
        HttpClient http = HttpClient.newHttpClient();
        try (CollibraClient client = builder()
                .httpClient(http)
                .username("ignored")
                .password("ignored")
                .build()) {
            sendRequest(client);
        }

        server.verify(
                1,
                postRequestedFor(urlEqualTo(ENDPOINT))
                        .withHeader("Authorization", absent())
                        .withHeader("User-Agent", matching("(?!Collibra Data Access SDK).*")));
        http.close();
    }

    /** A server that accepts the request but never answers must not block the caller forever. */
    @Test
    void requestTimeoutStopsWaitingForASilentServer() {
        server.resetAll();
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .willReturn(aResponse().withFixedDelay(5_000).withBody("{\"data\":{}}")));

        try (CollibraClient client =
                builder().requestTimeout(Duration.ofMillis(200)).build()) {
            long start = System.nanoTime();
            assertThatThrownBy(() -> client.user().getCurrentUser())
                    .isInstanceOf(ClientException.class)
                    .hasMessageContaining("giving up after 1 attempt(s)")
                    .hasRootCauseInstanceOf(java.net.http.HttpTimeoutException.class);
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(4));
        }
    }

    /** A timed-out attempt is retried like any other transport failure. */
    @Test
    void timedOutAttemptsAreRetried() {
        server.resetAll();
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .willReturn(aResponse().withFixedDelay(2_000).withBody("{\"data\":{}}")));

        try (CollibraClient client =
                builder().requestTimeout(Duration.ofMillis(100)).retryMax(2).build()) {
            assertThatThrownBy(() -> client.user().getCurrentUser())
                    .hasMessageContaining("giving up after 3 attempt(s)");
        }
        server.verify(3, postRequestedFor(urlEqualTo(ENDPOINT)));
    }
}
