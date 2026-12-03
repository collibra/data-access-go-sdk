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

import java.util.List;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.DataSourceFilterInput;
import com.collibra.dataaccess.sdk.types.DataSourceInput;
import com.collibra.dataaccess.sdk.types.DataSourceMetaDataInput;
import com.collibra.dataaccess.sdk.types.DataSourceOrderByInput;
import com.collibra.dataaccess.sdk.types.DataSourceSyncRequest;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.SyncParameterValueInput;
import com.collibra.dataaccess.sdk.types.SyncParameterValuesInput;

class DataSourceClientTest extends WireMockSupport {
    private static final String DS = "{\"__typename\":\"DataSource\",\"id\":\"ds1\",\"name\":\"My DS\"}";

    private static String error(String type, String message) {
        return "{\"__typename\":\"%s\",\"message\":\"%s\"}".formatted(type, message);
    }

    private void verifyRequest(String operationName, String variablesJson) {
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"%s\",\"variables\":%s}".formatted(operationName, variablesJson),
                        true,
                        true)));
    }

    // createDataSource

    @Test
    void createDataSourceReturnsDataSource() {
        respondWithData("{\"createDataSource\":" + DS + "}");

        var input = new DataSourceInput();
        input.setName("My DS");
        var created = client.dataSource().createDataSource(input);

        assertThat(created.getId()).isEqualTo("ds1");
        assertThat(created.getName()).isEqualTo("My DS");
        verifyRequest("CreateDataSource", "{\"input\":{\"name\":\"My DS\"}}");
    }

    @Test
    void createDataSourceMapsNotFound() {
        respondWithData("{\"createDataSource\":" + error("NotFoundError", "no parent") + "}");

        assertThatThrownBy(() -> client.dataSource().createDataSource(new DataSourceInput()))
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEmpty();
                    assertThat(e.getServerMessage()).isEqualTo("no parent");
                });
    }

    @Test
    void createDataSourceMapsPermissionDenied() {
        respondWithData("{\"createDataSource\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().createDataSource(new DataSourceInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for createDataSource: nope");
    }

    @Test
    void createDataSourceRejectsUnknownVariant() {
        respondWithData("{\"createDataSource\":" + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.dataSource().createDataSource(new DataSourceInput()))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // updateDataSource

    @Test
    void updateDataSourceReturnsDataSource() {
        respondWithData("{\"updateDataSource\":" + DS + "}");

        var input = new DataSourceInput();
        input.setName("My DS");
        var updated = client.dataSource().updateDataSource("ds1", input);

        assertThat(updated.getId()).isEqualTo("ds1");
        verifyRequest("UpdateDataSource", "{\"id\":\"ds1\",\"input\":{\"name\":\"My DS\"}}");
    }

    @Test
    void updateDataSourceMapsNotFound() {
        respondWithData("{\"updateDataSource\":" + error("NotFoundError", "gone") + "}");

        assertThatThrownBy(() -> client.dataSource().updateDataSource("ds1", new DataSourceInput()))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ds1"));
    }

    @Test
    void updateDataSourceMapsPermissionDenied() {
        respondWithData("{\"updateDataSource\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().updateDataSource("ds1", new DataSourceInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for updateDataSource: nope");
    }

    @Test
    void updateDataSourceRejectsUnknownVariant() {
        respondWithData("{\"updateDataSource\":null}");

        assertThatThrownBy(() -> client.dataSource().updateDataSource("ds1", new DataSourceInput()))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // deleteDataSource

    @Test
    void deleteDataSourceSucceeds() {
        respondWithData("{\"deleteDataSource\":{\"__typename\":\"DeleteDataSource\",\"success\":true}}");

        client.dataSource().deleteDataSource("ds1");

        verifyRequest("DeleteDataSource", "{\"id\":\"ds1\"}");
    }

    @Test
    void deleteDataSourceMapsPermissionDenied() {
        respondWithData("{\"deleteDataSource\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().deleteDataSource("ds1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for deleteDataSource: nope");
    }

    @Test
    void deleteDataSourceRejectsUnknownVariant() {
        respondWithData("{\"deleteDataSource\":" + error("NotFoundError", "gone") + "}");

        assertThatThrownBy(() -> client.dataSource().deleteDataSource("ds1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // getDataSource

    @Test
    void getDataSourceReturnsDataSource() {
        respondWithData("{\"dataSource\":" + DS + "}");

        assertThat(client.dataSource().getDataSource("ds1").getName()).isEqualTo("My DS");
        verifyRequest("GetDataSource", "{\"id\":\"ds1\"}");
    }

    @Test
    void getDataSourceMapsNotFound() {
        respondWithData("{\"dataSource\":" + error("NotFoundError", "Data source not found") + "}");

        assertThatThrownBy(() -> client.dataSource().getDataSource("ds1"))
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEqualTo("ds1");
                    assertThat(e.getMessage()).contains("Data source not found");
                });
    }

    @Test
    void getDataSourceMapsPermissionDenied() {
        respondWithData("{\"dataSource\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().getDataSource("ds1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for dataSource: nope");
    }

    @Test
    void getDataSourceRejectsUnknownVariant() {
        respondWithData("{\"dataSource\":" + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.dataSource().getDataSource("ds1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // getMaskingMetadata

    @Test
    void getMaskingMetadataReturnsMetadata() {
        respondWithData("""
        {"dataSource":{"__typename":"DataSource","maskingMetadata":{"defaultMaskExternalName":"MASK",
         "maskTypes":[{"externalId":"m1","displayName":"Mask 1","description":"d","dataTypes":["text"]}]}}}
        """);

        var metadata = client.dataSource().getMaskingMetadata("ds1");

        assertThat(metadata.getDefaultMaskExternalName()).isEqualTo("MASK");
        assertThat(metadata.getMaskTypes()).singleElement().satisfies(m -> assertThat(m.getExternalId())
                .isEqualTo("m1"));
        verifyRequest("DataSourceMaskInformation", "{\"id\":\"ds1\"}");
    }

    @Test
    void getMaskingMetadataIsNullWhenAbsent() {
        respondWithData("{\"dataSource\":{\"__typename\":\"DataSource\",\"maskingMetadata\":null}}");

        assertThat(client.dataSource().getMaskingMetadata("ds1")).isNull();
    }

    @Test
    void getMaskingMetadataMapsNotFound() {
        respondWithData("{\"dataSource\":" + error("NotFoundError", "gone") + "}");

        assertThatThrownBy(() -> client.dataSource().getMaskingMetadata("ds1"))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ds1"));
    }

    @Test
    void getMaskingMetadataMapsPermissionDenied() {
        respondWithData("{\"dataSource\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().getMaskingMetadata("ds1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for dataSource: nope");
    }

    @Test
    void getMaskingMetadataRejectsUnknownVariant() {
        respondWithData("{\"dataSource\":" + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.dataSource().getMaskingMetadata("ds1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // getUsageMetadata

    @Test
    void getUsageMetadataReturnsTimestamps() {
        respondWithData("""
        {"dataSource":{"__typename":"DataSource","usageFirstUsed":"2024-01-02T03:04:05Z",
         "usageLastUsed":"2024-02-03T04:05:06Z"}}
        """);

        DataSource usage = client.dataSource().getUsageMetadata("ds1");

        assertThat(usage.getUsageFirstUsed()).hasToString("2024-01-02T03:04:05Z");
        assertThat(usage.getUsageLastUsed()).hasToString("2024-02-03T04:05:06Z");
        verifyRequest("DataSourceUsageMetadata", "{\"dataSourceId\":\"ds1\"}");
    }

    @Test
    void getUsageMetadataMapsNotFound() {
        respondWithData("{\"dataSource\":" + error("NotFoundError", "gone") + "}");

        assertThatThrownBy(() -> client.dataSource().getUsageMetadata("ds1"))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ds1"));
    }

    @Test
    void getUsageMetadataMapsPermissionDenied() {
        respondWithData("{\"dataSource\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().getUsageMetadata("ds1"))
                .isInstanceOf(PermissionDeniedException.class);
    }

    @Test
    void getUsageMetadataMapsInvalidInput() {
        respondWithData("{\"dataSource\":" + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.dataSource().getUsageMetadata("ds1"))
                .isInstanceOf(InvalidInputException.class)
                .hasMessage("invalid input: bad");
    }

    // listDataSources

    private static String connection(boolean hasNext, String... ids) {
        var edges = new StringBuilder();
        for (String id : ids) {
            if (edges.length() > 0) {
                edges.append(',');
            }
            edges.append("{\"cursor\":\"c-%s\",\"node\":{\"__typename\":\"DataSource\",\"id\":\"%s\",\"name\":\"%s\"}}"
                    .formatted(id, id, id));
        }
        return "{\"dataSources\":{\"__typename\":\"DataSourceConnection\",\"pageInfo\":{\"hasNextPage\":%s},\"edges\":[%s]}}"
                .formatted(hasNext, edges);
    }

    @Test
    void listDataSourcesFollowsCursorsAcrossPages() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .atPriority(5)
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":" + connection(true, "a", "b") + "}")));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .atPriority(1)
                .withRequestBody(matchingJsonPath("$.variables[?(@.after == 'c-b')]"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":" + connection(false, "c") + "}")));

        var ids = client.dataSource().listDataSources().map(DataSource::getId).toList();

        assertThat(ids).containsExactly("a", "b", "c");
        server.verify(
                2,
                postRequestedFor(urlEqualTo(ENDPOINT))
                        .withRequestBody(matchingJsonPath("$.variables[?(@.limit == 25)]")));
    }

    @Test
    void listDataSourcesSkipsNullNodes() {
        respondWithData("""
        {"dataSources":{"__typename":"DataSourceConnection","pageInfo":{"hasNextPage":false},
         "edges":[{"cursor":"c1","node":null},
                  {"cursor":"c2","node":{"__typename":"DataSource","id":"a"}}]}}
        """);

        assertThat(client.dataSource().listDataSources().map(DataSource::getId).toList())
                .containsExactly("a");
    }

    @Test
    void listDataSourcesSendsOrderFilterAndSearch() {
        respondWithData(connection(false));

        var order = DataSourceOrderByInput.newBuilder().name(Sort.Desc).build();
        var filter = DataSourceFilterInput.newBuilder()._parent("p1").build();
        var options = new DataSourceListOptions().order(order).filter(filter).search("tok");

        assertThat(client.dataSource().listDataSources(options).toList()).isEmpty();

        server.verify(postRequestedFor(urlEqualTo(ENDPOINT)).withRequestBody(equalToJson("""
                    {"operationName":"ListDataSources","variables":{"limit":25,
                      "filter":{"parent":"p1","search":"tok"},"order":[{"name":"Desc"}]}}
                    """, true, true)));
        assertThat(filter.getSearch()).isNull();
    }

    @Test
    void listDataSourcesMapsPermissionDenied() {
        respondWithData("{\"dataSources\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().listDataSources().toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listDataSources: nope");
    }

    @Test
    void listDataSourcesMapsInvalidInput() {
        respondWithData("{\"dataSources\":" + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.dataSource().listDataSources().toList())
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void listDataSourcesRejectsUnknownVariant() {
        respondWithData("{\"dataSources\":" + error("NotFoundError", "gone") + "}");

        assertThatThrownBy(() -> client.dataSource().listDataSources().toList())
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // setDataSourceMetadata

    @Test
    void setDataSourceMetadataReturnsDataSource() {
        respondWithData("{\"setDataSourceMetaData\":" + DS + "}");

        var metadata = new DataSourceMetaDataInput();
        metadata.setType("snowflake");
        var result = client.dataSource().setDataSourceMetadata("ds1", metadata);

        assertThat(result.getId()).isEqualTo("ds1");
        verifyRequest("SetDataSourceMetadata", "{\"dsID\":\"ds1\",\"input\":{\"type\":\"snowflake\"}}");
    }

    @Test
    void setDataSourceMetadataMapsNotFound() {
        respondWithData("{\"setDataSourceMetaData\":" + error("NotFoundError", "gone") + "}");

        assertThatThrownBy(() -> client.dataSource().setDataSourceMetadata("ds1", new DataSourceMetaDataInput()))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ds1"));
    }

    @Test
    void setDataSourceMetadataMapsPermissionDenied() {
        respondWithData("{\"setDataSourceMetaData\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().setDataSourceMetadata("ds1", new DataSourceMetaDataInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for setDataSourceMetadata: nope");
    }

    @Test
    void setDataSourceMetadataRejectsUnknownVariant() {
        respondWithData("{\"setDataSourceMetaData\":" + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.dataSource().setDataSourceMetadata("ds1", new DataSourceMetaDataInput()))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // triggerDataSourceAgentSync

    private static DataSourceSyncRequest syncRequest() {
        return DataSourceSyncRequest.newBuilder()
                .dataSourceId("ds1")
                .dataObjectSync(true)
                .build();
    }

    @Test
    void triggerDataSourceAgentSyncReturnsDataSource() {
        respondWithData("{\"triggerDataSourceAgentSync\":" + DS + "}");

        var result = client.dataSource().triggerDataSourceAgentSync(syncRequest());

        assertThat(result.getId()).isEqualTo("ds1");
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.operationName", equalTo("TriggerDataSourceAgentSync")))
                .withRequestBody(matchingJsonPath("$.variables.request.dataSourceId", equalTo("ds1")))
                .withRequestBody(matchingJsonPath("$.variables.request.dataObjectSync", equalTo("true"))));
    }

    @Test
    void triggerDataSourceAgentSyncMapsNotFound() {
        respondWithData("{\"triggerDataSourceAgentSync\":" + error("NotFoundError", "gone") + "}");

        assertThatThrownBy(() -> client.dataSource().triggerDataSourceAgentSync(syncRequest()))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ds1"));
    }

    @Test
    void triggerDataSourceAgentSyncMapsPermissionDenied() {
        respondWithData("{\"triggerDataSourceAgentSync\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().triggerDataSourceAgentSync(syncRequest()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for triggerDataSourceAgentSync: nope");
    }

    @Test
    void triggerDataSourceAgentSyncMapsInvalidInput() {
        respondWithData("{\"triggerDataSourceAgentSync\":" + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.dataSource().triggerDataSourceAgentSync(syncRequest()))
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void triggerDataSourceAgentSyncRejectsUnknownVariant() {
        respondWithData("{\"triggerDataSourceAgentSync\":null}");

        assertThatThrownBy(() -> client.dataSource().triggerDataSourceAgentSync(syncRequest()))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // setSyncConfigurationParameterValues

    private static SyncParameterValuesInput syncValues() {
        return new SyncParameterValuesInput(
                "ds1",
                List.of(
                        new SyncParameterValueInput("global.flag", true),
                        new SyncParameterValueInput("global.size", 42),
                        new SyncParameterValueInput("global.name", "tag")));
    }

    @Test
    void setSyncConfigurationParameterValuesSendsJsonEncodedValues() {
        respondWithData("{\"setSyncConfigurationParameterValues\":" + DS + "}");

        var result = client.dataSource().setSyncConfigurationParameterValues(syncValues());

        assertThat(result.getId()).isEqualTo("ds1");
        verifyRequest("SetSyncConfigurationParameterValues", """
        {"input":{"dataSourceId":"ds1","values":[
          {"path":"global.flag","value":"true"},
          {"path":"global.size","value":"42"},
          {"path":"global.name","value":"\\"tag\\""}]}}
        """);
    }

    @Test
    void setSyncConfigurationParameterValuesMapsNotFound() {
        respondWithData("{\"setSyncConfigurationParameterValues\":" + error("NotFoundError", "gone") + "}");

        assertThatThrownBy(() -> client.dataSource().setSyncConfigurationParameterValues(syncValues()))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ds1"));
    }

    @Test
    void setSyncConfigurationParameterValuesMapsPermissionDenied() {
        respondWithData("{\"setSyncConfigurationParameterValues\":" + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.dataSource().setSyncConfigurationParameterValues(syncValues()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for setSyncConfigurationParameterValues: nope");
    }

    @Test
    void setSyncConfigurationParameterValuesMapsInvalidInput() {
        respondWithData("{\"setSyncConfigurationParameterValues\":" + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.dataSource().setSyncConfigurationParameterValues(syncValues()))
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void setSyncConfigurationParameterValuesRejectsUnknownVariant() {
        respondWithData("{\"setSyncConfigurationParameterValues\":null}");

        assertThatThrownBy(() -> client.dataSource().setSyncConfigurationParameterValues(syncValues()))
                .isInstanceOf(UnexpectedResponseException.class);
    }
}
