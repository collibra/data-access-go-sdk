package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.matching;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.types.SyncJobForEdgeDataSourceInput;

class SiteServiceTest extends WireMockSupport {
    @Test
    void siteInfoReturnsResponse() {
        respondWithData("""
        {"edgeSiteInfo": {"__typename": "EdgeSiteInfoResponse", "edgeSiteId": "s1",
          "connectors": [{"__typename": "SyncConnectionInfo", "dataSourceType": "snowflake",
                          "agentVersion": "1.0", "connectorVersion": "2.0"}]}}
        """);

        var info = client.site().siteInfo("s1");

        assertThat(info.getEdgeSiteId()).isEqualTo("s1");
        assertThat(info.getConnectors()).singleElement().satisfies(c -> {
            assertThat(c.getDataSourceType()).isEqualTo("snowflake");
            assertThat(c.getConnectorVersion()).isEqualTo("2.0");
        });
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withHeader("Authorization", equalTo("Basic dXNlcjpzZWNyZXQ="))
                .withHeader("User-Agent", matching("Collibra Data Access SDK/.*"))
                .withRequestBody(
                        equalToJson("{\"operationName\":\"EdgeSiteInfo\",\"variables\":{\"site\":\"s1\"}}", true, true))
                .withRequestBody(matching(".*query EdgeSiteInfo.*__typename.*")));
    }

    @Test
    void siteInfoMapsNotFound() {
        respondWithData("{\"edgeSiteInfo\": {\"__typename\": \"NotFoundError\", \"message\": \"no such site\"}}");

        assertThatThrownBy(() -> client.site().siteInfo("s1")).isInstanceOfSatisfying(NotFoundException.class, e -> {
            assertThat(e.getId()).isEqualTo("s1");
            assertThat(e.getServerMessage()).isEqualTo("no such site");
        });
    }

    @Test
    void siteInfoMapsPermissionDenied() {
        respondWithData("{\"edgeSiteInfo\": {\"__typename\": \"PermissionDeniedError\", \"message\": \"nope\"}}");

        assertThatThrownBy(() -> client.site().siteInfo("s1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for edgeSiteInfo: nope");
    }

    @Test
    void nextSyncJobIsNullWhenThereIsNone() {
        respondWithData("{\"nextSyncJobForEdgeDataSource\": null}");

        var input = new SyncJobForEdgeDataSourceInput();
        input.setDataSourceId("ds");
        input.setEdgeSiteId("site");

        assertThat(client.site().nextSyncJobForEdgeDataSource(input)).isNull();
    }

    @Test
    void graphQlErrorsBecomeClientException() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"errors\":[{\"message\":\"boom\"}],\"data\":null}")));

        assertThatThrownBy(() -> client.site().siteInfo("s1"))
                .isInstanceOf(ClientException.class)
                .hasMessage("client error: boom");
    }
}
