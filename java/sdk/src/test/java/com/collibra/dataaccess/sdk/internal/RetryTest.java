package com.collibra.dataaccess.sdk.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.TestServers;
import com.collibra.dataaccess.sdk.exception.ClientException;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.stubbing.Scenario;

class RetryTest {
    private static final String ENDPOINT = "/dataAccess/query";
    private WireMockServer server;

    @BeforeEach
    void start() {
        server = TestServers.start();
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop();
    }

    private CollibraClient client(int retries) {
        return CollibraClient.builder(TestServers.url(server))
                .retryMax(retries)
                .requestTimeout(Duration.ofSeconds(20))
                .retryWaitMin(Duration.ofMillis(1))
                .retryWaitMax(Duration.ofMillis(5))
                .build();
    }

    @Test
    void retriesServerErrorsThenSucceeds() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .inScenario("flaky")
                .whenScenarioStateIs(Scenario.STARTED)
                .willReturn(aResponse().withStatus(503))
                .willSetStateTo("recovered"));
        server.stubFor(
                post(urlEqualTo(ENDPOINT))
                        .inScenario("flaky")
                        .whenScenarioStateIs("recovered")
                        .willReturn(
                                aResponse()
                                        .withBody(
                                                "{\"data\":{\"edgeSiteInfo\":{\"__typename\":\"EdgeSiteInfoResponse\",\"edgeSiteId\":\"s\",\"connectors\":[]}}}")));

        try (CollibraClient client = client(3)) {
            assertThat(client.site().siteInfo("s").getEdgeSiteId()).isEqualTo("s");
        }
        server.verify(2, postRequestedFor(urlEqualTo(ENDPOINT)));
    }

    @Test
    void givesUpAfterRetryMax() {
        server.stubFor(post(urlEqualTo(ENDPOINT)).willReturn(aResponse().withStatus(500)));

        try (CollibraClient client = client(2)) {
            assertThatThrownBy(() -> client.site().siteInfo("s"))
                    .isInstanceOf(ClientException.class)
                    .hasMessageContaining("giving up after 3 attempt(s)");
        }
        server.verify(3, postRequestedFor(urlEqualTo(ENDPOINT)));
    }

    @Test
    void doesNotRetryClientErrors() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .willReturn(aResponse().withStatus(401).withBody("denied")));

        try (CollibraClient client = client(3)) {
            assertThatThrownBy(() -> client.site().siteInfo("s"))
                    .isInstanceOf(ClientException.class)
                    .hasMessageContaining("401");
        }
        server.verify(1, postRequestedFor(urlEqualTo(ENDPOINT)));
    }
}
