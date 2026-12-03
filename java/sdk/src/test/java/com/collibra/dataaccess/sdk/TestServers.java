package com.collibra.dataaccess.sdk;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;

/**
 * Starts WireMock servers that cannot be confused with other local services.
 *
 * <p>Developer machines and CI hosts run other listeners on loopback ports (SSH tunnels, proxies).
 * On macOS and Linux a server bound to the wildcard address can share a port with one bound to
 * {@code 127.0.0.1}, and a client that connects to {@code 127.0.0.1} then reaches the other
 * service. Binding to {@code 127.0.0.1} turns such a clash into a failure to start, which is
 * retried here with another port.
 */
public final class TestServers {
    private static final int ATTEMPTS = 20;

    private TestServers() {}

    /** Starts a server on a free port of the loopback interface. */
    public static WireMockServer start() {
        RuntimeException last = null;
        for (int attempt = 0; attempt < ATTEMPTS; attempt++) {
            var server = new WireMockServer(
                    WireMockConfiguration.options().bindAddress("127.0.0.1").dynamicPort());
            try {
                server.start();
                return server;
            } catch (RuntimeException e) {
                last = e;
            }
        }
        throw new IllegalStateException(
                "Could not start a WireMock server after %d attempts".formatted(ATTEMPTS), last);
    }

    /** The base URL of a server started by {@link #start()}. */
    public static String url(WireMockServer server) {
        return "http://127.0.0.1:" + server.port();
    }
}
