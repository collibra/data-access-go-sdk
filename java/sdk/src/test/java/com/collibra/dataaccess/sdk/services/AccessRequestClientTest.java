package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.AccessRequestInput;

class AccessRequestClientTest extends WireMockSupport {
    private static AccessRequestInput input() {
        var input = new AccessRequestInput();
        input.setName("req");
        return input;
    }

    @Test
    void createReturnsAccessRequest() {
        respondWithData("{\"createAccessRequest\": {\"__typename\":\"AccessRequest\",\"id\":\"r1\","
                + "\"name\":\"req\",\"description\":\"d\"}}");

        var request = client.accessRequest().createAccessRequest(input());

        assertThat(request.getId()).isEqualTo("r1");
        assertThat(request.getName()).isEqualTo("req");
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"CreateAccessRequest\"," + "\"variables\":{\"input\":{\"name\":\"req\"}}}",
                        true,
                        true)));
    }

    @Test
    void createMapsErrors() {
        respondWithData("{\"createAccessRequest\": {\"__typename\":\"PermissionDeniedError\",\"message\":\"nope\"}}");
        assertThatThrownBy(() -> client.accessRequest().createAccessRequest(input()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for createAccessRequest: nope");

        respondWithData("{\"createAccessRequest\": {\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}");
        assertThatThrownBy(() -> client.accessRequest().createAccessRequest(input()))
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEmpty();
                    assertThat(e.getServerMessage()).isEqualTo("gone");
                });

        respondWithData("{\"createAccessRequest\": {\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}");
        assertThatThrownBy(() -> client.accessRequest().createAccessRequest(input()))
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void createRejectsNullResult() {
        respondWithData("{\"createAccessRequest\": null}");

        assertThatThrownBy(() -> client.accessRequest().createAccessRequest(input()))
                .isInstanceOf(UnexpectedResponseException.class);
    }
}
