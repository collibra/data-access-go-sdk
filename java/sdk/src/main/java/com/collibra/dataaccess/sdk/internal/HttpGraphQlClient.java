package com.collibra.dataaccess.sdk.internal;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.GraphQlErrorException;
import com.collibra.dataaccess.sdk.exception.HttpStatusException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** A {@link GraphQlClient} that speaks GraphQL over HTTP POST, with retries. */
public final class HttpGraphQlClient implements GraphQlClient {
    private static final Logger LOG = LoggerFactory.getLogger(HttpGraphQlClient.class);
    private static final int MAX_ERROR_BODY = 500;

    private final HttpClient http;
    private final URI uri;
    private final Consumer<HttpRequest.Builder> headers;
    private final Duration requestTimeout;
    private final OperationRegistry registry;
    private final int retryMax;
    private final Duration retryWaitMin;
    private final Duration retryWaitMax;
    private final Backoff backoff;
    private final Logger logger;

    /**
     * Creates a client.
     *
     * @param headers adds authentication and other headers to every request
     * @param requestTimeout how long to wait for each response, or {@code null} for no limit
     * @param retryMax how many times a failed request is retried; zero disables retrying
     * @param logger where retries are logged
     */
    public HttpGraphQlClient(
            HttpClient http,
            URI uri,
            Consumer<HttpRequest.Builder> headers,
            Duration requestTimeout,
            OperationRegistry registry,
            int retryMax,
            Duration retryWaitMin,
            Duration retryWaitMax,
            Backoff backoff,
            Logger logger) {
        this.http = http;
        this.uri = uri;
        this.headers = headers;
        this.requestTimeout = requestTimeout;
        this.registry = registry;
        this.retryMax = retryMax;
        this.retryWaitMin = retryWaitMin;
        this.retryWaitMax = retryWaitMax;
        this.backoff = backoff;
        this.logger = logger != null ? logger : LOG;
    }

    @Override
    public GraphQlResponse execute(String operationName, Map<String, Object> variables) {
        ObjectNode body = Json.MAPPER.createObjectNode();
        body.put("query", registry.document(operationName));
        body.put("operationName", operationName);
        body.set("variables", Json.MAPPER.valueToTree(variables == null ? Map.of() : variables));

        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json");
        headers.accept(request);
        if (requestTimeout != null) {
            request.timeout(requestTimeout);
        }
        try {
            request.POST(
                    HttpRequest.BodyPublishers.ofString(Json.MAPPER.writeValueAsString(body), StandardCharsets.UTF_8));
        } catch (JsonProcessingException e) {
            throw new ClientException(e);
        }

        HttpResponse<String> response = send(request.build(), operationName);
        return parse(response);
    }

    private HttpResponse<String> send(HttpRequest request, String operationName) {
        int attempts = retryMax + 1;
        for (int attempt = 0; ; attempt++) {
            HttpResponse<String> response = null;
            IOException failure = null;
            try {
                response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            } catch (IOException e) {
                failure = e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ClientException(e);
            }

            if (failure == null && !shouldRetry(response)) {
                return response;
            }
            if (attempt >= retryMax) {
                String reason = failure != null ? failure.toString() : "status " + response.statusCode();
                String message = "giving up after %d attempt(s): %s".formatted(attempts, reason);
                if (failure != null) {
                    throw new ClientException(new IOException(message, failure));
                }
                throw new HttpStatusException(response.statusCode(), message);
            }

            Duration wait = backoff.wait(retryWaitMin, retryWaitMax, attempt, response);
            logger.debug(
                    "request to {} failed ({}), retrying in {} ({} left)",
                    operationName,
                    failure != null ? failure.toString() : "status " + response.statusCode(),
                    wait,
                    retryMax - attempt);
            try {
                Thread.sleep(wait);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ClientException(e);
            }
        }
    }

    /** Like go-retryablehttp's default policy: retry on 429 and on 5xx other than 501. */
    private static boolean shouldRetry(HttpResponse<?> response) {
        int status = response.statusCode();
        return status == 429 || status >= 500 && status != 501;
    }

    private static GraphQlResponse parse(HttpResponse<String> response) {
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            String body = response.body();
            throw new HttpStatusException(
                    response.statusCode(),
                    "returned error %d: %s"
                            .formatted(
                                    response.statusCode(),
                                    body.length() > MAX_ERROR_BODY ? body.substring(0, MAX_ERROR_BODY) + "..." : body));
        }
        JsonNode root;
        try {
            root = Json.MAPPER.readTree(response.body());
        } catch (JsonProcessingException e) {
            throw new ClientException(e);
        }
        JsonNode errors = root.get("errors");
        if (errors != null && errors.isArray() && !errors.isEmpty()) {
            var graphQlErrors = new ArrayList<GraphQlErrorException.GraphQlError>();
            errors.forEach(error -> graphQlErrors.add(new GraphQlErrorException.GraphQlError(
                    error.path("message").asText(error.toString()),
                    error.has("extensions")
                            ? Json.MAPPER.convertValue(
                                    error.get("extensions"), new TypeReference<Map<String, Object>>() {})
                            : null)));
            throw new GraphQlErrorException(graphQlErrors);
        }
        JsonNode data = root.get("data");
        if (data == null || data.isNull()) {
            throw new ClientException("response has no data");
        }
        return new GraphQlResponse(data);
    }
}
