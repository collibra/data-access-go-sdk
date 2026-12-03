package com.collibra.dataaccess.sdk.services;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.TestServers;
import com.github.tomakehurst.wiremock.WireMockServer;

/** Runs a service test against a fake Collibra server. */
abstract class WireMockSupport {
    static final String ENDPOINT = "/dataAccess/query";

    WireMockServer server;
    CollibraClient client;

    @BeforeEach
    void startServer() {
        server = TestServers.start();
        server.start();
        client = CollibraClient.builder(TestServers.url(server))
                .username("user")
                .password("secret")
                .retryMax(0)
                .requestTimeout(Duration.ofSeconds(20))
                .retryWaitMin(Duration.ofMillis(1))
                .build();
    }

    @AfterEach
    void stopServer() {
        client.close();
        server.stop();
    }

    /** Answers every request with the given GraphQL {@code data} JSON. */
    void respondWithData(String dataJson) {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":" + dataJson + "}")));
    }

    void respondWithData(String operationName, String dataJson) {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath(
                        "$.operationName", com.github.tomakehurst.wiremock.client.WireMock.equalTo(operationName)))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":" + dataJson + "}")));
    }
}
