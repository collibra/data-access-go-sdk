package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.AccessControlAction;
import com.collibra.dataaccess.sdk.types.ExportAccessControl;
import com.collibra.dataaccess.sdk.types.ExportColumnMask;
import com.collibra.dataaccess.sdk.types.ExportRowFilter;

class ExporterClientTest extends WireMockSupport {
    private static final UUID FLOW = UUID.fromString("11111111-2222-3333-4444-555555555555");

    private void verifyRequest(String operation, String variablesJson) {
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"%s\",\"variables\":%s}".formatted(operation, variablesJson),
                        true,
                        true)));
    }

    private static String page(int lastSequenceId, String... items) {
        return "{\"data\":{\"fetchExportAccessControls\":{\"__typename\":\"ExportAccessControls\","
                + "\"lastSequenceId\":"
                + lastSequenceId
                + ",\"accessControls\":["
                + String.join(",", items)
                + "]}}}";
    }

    private void stubPage(String afterValue, int status, String body) {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.variables.after", equalTo(afterValue)))
                .willReturn(aResponse()
                        .withStatus(status)
                        .withHeader("Content-Type", "application/json")
                        .withBody(body)));
    }

    @Test
    void startExportFlowSendsDefaultOptions() {
        respondWithData("{\"startExportFlow\":{\"__typename\":\"StartExportFlow\","
                + "\"flowId\":\"11111111-2222-3333-4444-555555555555\",\"lastSequenceId\":7,"
                + "\"startTime\":\"2026-01-01T00:00:00Z\"}}");

        var flow = client.exporter().startExportFlow(FLOW);

        assertThat(flow.getFlowId()).isEqualTo(FLOW);
        assertThat(flow.getLastSequenceId()).isEqualTo(7);
        assertThat(flow.getStartTime()).isEqualTo(Instant.parse("2026-01-01T00:00:00Z"));
        verifyRequest("TriggerExportFlow", "{\"flowId\":\"" + FLOW + "\",\"options\":{\"onlyOutOfSync\":false}}");
    }

    @Test
    void startExportFlowSendsOptions() {
        respondWithData("{\"startExportFlow\":{\"__typename\":\"StartExportFlow\",\"lastSequenceId\":0}}");

        client.exporter()
                .startExportFlow(
                        FLOW,
                        ExportOptions.outOfSyncOnly()
                                .supportsDiffActionsOnExport(AccessControlAction.Grant, AccessControlAction.Mask));

        verifyRequest(
                "TriggerExportFlow",
                "{\"flowId\":\""
                        + FLOW
                        + "\",\"options\":{\"onlyOutOfSync\":true,\"diffExportActions\":[\"Grant\",\"Mask\"]}}");
    }

    @Test
    void startExportFlowMapsErrors() {
        respondWithData("{\"startExportFlow\":{\"__typename\":\"PermissionDeniedError\",\"message\":\"no\"}}");
        assertThatThrownBy(() -> client.exporter().startExportFlow(FLOW))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for startExportFlow: no");

        respondWithData("{\"startExportFlow\":{\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}");
        assertThatThrownBy(() -> client.exporter().startExportFlow(FLOW)).isInstanceOf(NotFoundException.class);

        respondWithData("{\"startExportFlow\":{\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}");
        assertThatThrownBy(() -> client.exporter().startExportFlow(FLOW)).isInstanceOf(InvalidInputException.class);
    }

    @Test
    void finishExportFlowReturnsResult() {
        respondWithData("{\"finishExportFlow\": true}");

        assertThat(client.exporter().finishExportFlow(FLOW, Instant.EPOCH)).isTrue();
        verifyRequest("FinalizeExportFlow", "{\"flowId\":\"" + FLOW + "\",\"startTime\":\"1970-01-01T00:00:00Z\"}");
    }

    @Test
    void fetchExportAccessControlsStreamsPagesUntilEmpty() {
        stubPage(
                "0",
                200,
                page(
                        5,
                        "{\"__typename\":\"ExportAccessControl\",\"id\":\"ac1\",\"name\":\"n\"}",
                        "{\"__typename\":\"ExportColumnMask\"}"));
        stubPage("5", 200, page(9, "{\"__typename\":\"ExportRowFilter\"}"));
        stubPage("9", 200, page(9));

        var items = client.exporter().fetchExportAccessControls(FLOW).toList();

        assertThat(items).hasSize(3);
        assertThat(items.get(0)).isInstanceOfSatisfying(ExportAccessControl.class, ac -> assertThat(ac.getId())
                .isEqualTo("ac1"));
        assertThat(items.get(1)).isInstanceOf(ExportColumnMask.class);
        assertThat(items.get(2)).isInstanceOf(ExportRowFilter.class);
        verifyRequest("FetchExportAccessControls", "{\"flowId\":\"" + FLOW + "\",\"after\":0,\"limit\":10}");
    }

    @Test
    void fetchExportAccessControlsHonoursStartAndLastSequenceId() {
        stubPage("3", 200, page(8, "{\"__typename\":\"ExportRowFilter\"}"));

        var items = client.exporter()
                .fetchExportAccessControls(
                        FLOW,
                        new FetchExportAccessControlsOptions()
                                .startSequenceId(3)
                                .lastSequenceId(8))
                .toList();

        assertThat(items).hasSize(1);
        verifyRequest("FetchExportAccessControls", "{\"after\":3,\"limit\":10}");
    }

    @Test
    void fetchExportAccessControlsHalvesPageSizeOnRequestTimeout() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.variables.limit", equalTo("10")))
                .willReturn(aResponse().withStatus(408).withBody("timeout")));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.variables.limit", equalTo("5")))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody(page(4, "{\"__typename\":\"ExportRowFilter\"}"))));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.variables.after", equalTo("4")))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody(page(4))));

        var items = client.exporter().fetchExportAccessControls(FLOW).toList();

        assertThat(items).hasSize(1);
    }

    @Test
    void fetchExportAccessControlsGivesUpWhenSingleItemPagesTimeOut() {
        server.stubFor(post(urlEqualTo(ENDPOINT)).willReturn(aResponse().withStatus(408)));

        assertThatThrownBy(
                        () -> client.exporter().fetchExportAccessControls(FLOW).toList())
                .hasMessageContaining("408");
        verifyRequest("FetchExportAccessControls", "{\"limit\":1}");
    }

    @Test
    void fetchExportAccessControlsMapsErrors() {
        respondWithData(
                "{\"fetchExportAccessControls\":{\"__typename\":\"PermissionDeniedError\"," + "\"message\":\"no\"}}");
        assertThatThrownBy(
                        () -> client.exporter().fetchExportAccessControls(FLOW).toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for fetchExportAccessControls: no");

        respondWithData("{\"fetchExportAccessControls\":{\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}");
        assertThatThrownBy(
                        () -> client.exporter().fetchExportAccessControls(FLOW).toList())
                .isInstanceOf(NotFoundException.class);

        respondWithData("{\"fetchExportAccessControls\":{\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}");
        assertThatThrownBy(
                        () -> client.exporter().fetchExportAccessControls(FLOW).toList())
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void fetchExportAccessControlsRejectsNullResult() {
        respondWithData("{\"fetchExportAccessControls\": null}");

        assertThatThrownBy(
                        () -> client.exporter().fetchExportAccessControls(FLOW).toList())
                .isInstanceOf(UnexpectedResponseException.class);
    }
}
