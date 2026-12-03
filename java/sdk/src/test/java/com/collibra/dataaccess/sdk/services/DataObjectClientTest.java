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

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.DataAccessException;
import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.DataObject;
import com.collibra.dataaccess.sdk.types.DataObjectFilterInput;
import com.collibra.dataaccess.sdk.types.DataObjectOrderByInput;
import com.collibra.dataaccess.sdk.types.GroupedDataAccessReturnItem;
import com.collibra.dataaccess.sdk.types.Sort;

class DataObjectClientTest extends WireMockSupport {
    private static String error(String type, String message) {
        return "{\"__typename\":\"%s\",\"message\":\"%s\"}".formatted(type, message);
    }

    private void respondWithBody(String body) {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .atPriority(5)
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody(body)));
    }

    private void verifyOperation(String operationName) {
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.operationName", equalTo(operationName))));
    }

    // getDataObject

    @Test
    void getDataObjectReturnsDataObject() {
        respondWithData("""
        {"dataObject":{"__typename":"DataObject","id":"o1","name":"DEFAULT","fullName":"DB.DEFAULT",
         "dataSource":{"__typename":"DataSource","id":"ds1"}}}
        """);

        DataObject object = client.dataObject().getDataObject("o1");

        assertThat(object.getFullName()).isEqualTo("DB.DEFAULT");
        assertThat(object.getDataSource().getId()).isEqualTo("ds1");
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"GetDataObject\",\"variables\":{\"dataObjectId\":\"o1\"}}", true, true)));
    }

    @Test
    void getDataObjectRejectsMissingObject() {
        respondWithData("{\"dataObject\":null}");

        assertThatThrownBy(() -> client.dataObject().getDataObject("o1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // listDataObjects

    private static String edge(String id) {
        return "{\"cursor\":\"c-%s\",\"node\":{\"__typename\":\"DataObject\",\"id\":\"%s\",\"fullName\":\"%s\"}}"
                .formatted(id, id, id);
    }

    private static String objects(boolean hasNext, String... ids) {
        var edges = new StringBuilder();
        for (String id : ids) {
            if (edges.length() > 0) {
                edges.append(',');
            }
            edges.append(edge(id));
        }
        return "{\"data\":{\"dataObjects\":{\"__typename\":\"DataObjectConnection\",\"pageInfo\":{\"hasNextPage\":%s},\"edges\":[%s]}}}"
                .formatted(hasNext, edges);
    }

    @Test
    void listDataObjectsFollowsCursorsAcrossPages() {
        respondWithBody(objects(true, "a", "b"));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .atPriority(1)
                .withRequestBody(matchingJsonPath("$.variables[?(@.after == 'c-b')]"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody(objects(false, "c"))));

        assertThat(client.dataObject().listDataObjects().map(DataObject::getId).toList())
                .containsExactly("a", "b", "c");
        server.verify(
                2,
                postRequestedFor(urlEqualTo(ENDPOINT))
                        .withRequestBody(matchingJsonPath("$.variables[?(@.limit == 25)]")));
    }

    @Test
    void listDataObjectsSendsOrderAndFilter() {
        respondWithBody(objects(false));

        var options = new DataObjectListOptions()
                .order(DataObjectOrderByInput.newBuilder().fullName(Sort.Asc).build())
                .filter(DataObjectFilterInput.newBuilder()
                        .dataSources(List.of("ds1"))
                        .build());

        assertThat(client.dataObject().listDataObjects(options).toList()).isEmpty();

        server.verify(postRequestedFor(urlEqualTo(ENDPOINT)).withRequestBody(equalToJson("""
                    {"operationName":"ListDataObjects","variables":{"limit":25,
                      "filter":{"dataSources":["ds1"]},"order":[{"fullName":"Asc"}]}}
                    """, true, true)));
    }

    @Test
    void listDataObjectsMapsInvalidInput() {
        respondWithBody("{\"data\":{\"dataObjects\":" + error("InvalidInputError", "bad") + "}}");

        assertThatThrownBy(() -> client.dataObject().listDataObjects().toList())
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void listDataObjectsMapsNotFound() {
        respondWithBody("{\"data\":{\"dataObjects\":" + error("NotFoundError", "gone") + "}}");

        assertThatThrownBy(() -> client.dataObject().listDataObjects().toList())
                .isInstanceOfSatisfying(NotFoundException.class, e -> assertThat(e.getServerMessage())
                        .isEqualTo("gone"));
    }

    @Test
    void listDataObjectsMapsPermissionDenied() {
        respondWithBody("{\"data\":{\"dataObjects\":" + error("PermissionDeniedError", "nope") + "}}");

        assertThatThrownBy(() -> client.dataObject().listDataObjects().toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for dataObjectByExternalId: nope");
    }

    @Test
    void listDataObjectsRejectsUnknownVariant() {
        respondWithBody("{\"data\":{\"dataObjects\":null}}");

        assertThatThrownBy(() -> client.dataObject().listDataObjects().toList())
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // getDataObjectAccessList

    private static String accessItem(String userId) {
        return "{\"cursor\":\"c-%s\",\"node\":{\"__typename\":\"GroupedDataAccessReturnItem\",\"permissions\":[\"SELECT\"],\"user\":{\"__typename\":\"User\",\"id\":\"%s\"}}}"
                .formatted(userId, userId);
    }

    private static String accessList(boolean hasNext, String... userIds) {
        var edges = new StringBuilder();
        for (String id : userIds) {
            if (edges.length() > 0) {
                edges.append(',');
            }
            edges.append(accessItem(id));
        }
        return "{\"data\":{\"dataObject\":{\"__typename\":\"DataObject\",\"distinctAccess\":{\"__typename\":\"GroupedDataAccessReturnItemConnection\",\"pageInfo\":{\"hasNextPage\":%s},\"edges\":[%s]}}}}"
                .formatted(hasNext, edges);
    }

    private static String accessResult(String result) {
        return "{\"data\":{\"dataObject\":{\"__typename\":\"DataObject\",\"distinctAccess\":%s}}}".formatted(result);
    }

    @Test
    void getDataObjectAccessListFollowsCursorsAcrossPages() {
        respondWithBody(accessList(true, "u1", "u2"));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .atPriority(1)
                .withRequestBody(matchingJsonPath("$.variables[?(@.after == 'c-u2')]"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody(accessList(false, "u3"))));

        var users = client.dataObject()
                .getDataObjectAccessList("o1")
                .map(i -> i.getUser().getId())
                .toList();

        assertThat(users).containsExactly("u1", "u2", "u3");
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.operationName", equalTo("GetDataObjectAccessList")))
                .withRequestBody(matchingJsonPath("$.variables[?(@.dataObjectId == 'o1')]")));
    }

    @Test
    void getDataObjectAccessListMapsNotFoundResult() {
        respondWithBody(accessResult(error("NotFoundError", "no such object")));

        assertThatThrownBy(
                        () -> client.dataObject().getDataObjectAccessList("o1").toList())
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEqualTo("o1");
                    assertThat(e.getServerMessage()).isEqualTo("no such object");
                });
    }

    @Test
    void getDataObjectAccessListMapsNotFoundGraphQlError() {
        respondWithBody("{\"errors\":[{\"message\":\"Data object o1 not found (NOT_FOUND)\"}],\"data\":null}");

        assertThatThrownBy(
                        () -> client.dataObject().getDataObjectAccessList("o1").toList())
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEqualTo("o1");
                    assertThat(e.getServerMessage()).isEqualTo("Data object o1 not found (NOT_FOUND)");
                });
    }

    @Test
    void getDataObjectAccessListKeepsOtherGraphQlErrorsAsClientErrors() {
        respondWithBody("{\"errors\":[{\"message\":\"boom\"}],\"data\":null}");

        assertThatThrownBy(
                        () -> client.dataObject().getDataObjectAccessList("o1").toList())
                .isInstanceOf(ClientException.class);
    }

    @Test
    void getDataObjectAccessListMapsPermissionDenied() {
        respondWithBody(accessResult(error("PermissionDeniedError", "nope")));

        assertThatThrownBy(
                        () -> client.dataObject().getDataObjectAccessList("o1").toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for getDataObjectAccessList: nope");
    }

    @Test
    void getDataObjectAccessListMapsInvalidInput() {
        respondWithBody(accessResult(error("InvalidInputError", "bad")));

        assertThatThrownBy(
                        () -> client.dataObject().getDataObjectAccessList("o1").toList())
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void getDataObjectAccessListRejectsUnknownVariant() {
        respondWithBody(accessResult("null"));

        assertThatThrownBy(
                        () -> client.dataObject().getDataObjectAccessList("o1").toList())
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // getUserAccessToDataObject

    @Test
    void getUserAccessToDataObjectFindsTheUser() {
        respondWithBody(accessList(false, "u1", "u2"));

        GroupedDataAccessReturnItem item = client.dataObject().getUserAccessToDataObject("o1", "u2");

        assertThat(item).isNotNull();
        assertThat(item.getUser().getId()).isEqualTo("u2");
        assertThat(item.getPermissions()).containsExactly("SELECT");
    }

    @Test
    void getUserAccessToDataObjectIsNullWhenTheUserHasNoAccess() {
        respondWithBody(accessList(false, "u1"));

        assertThat(client.dataObject().getUserAccessToDataObject("o1", "other")).isNull();
    }

    @Test
    void getUserAccessToDataObjectPropagatesErrors() {
        respondWithBody(accessResult(error("PermissionDeniedError", "nope")));

        assertThatThrownBy(() -> client.dataObject().getUserAccessToDataObject("o1", "u1"))
                .isInstanceOf(PermissionDeniedException.class);
    }

    // getDataObjectIdByName

    private static String byExternalId(String result) {
        return "{\"data\":{\"dataObjects\":%s}}".formatted(result);
    }

    @Test
    void getDataObjectIdByNameReturnsTheId() {
        respondWithBody(
                byExternalId(
                        "{\"__typename\":\"DataObjectConnection\",\"edges\":[{\"node\":{\"__typename\":\"DataObject\",\"id\":\"o1\"}}]}"));

        var id = client.dataObject()
                .getDataObjectIdByName("DB.DEFAULT", "ds1", new DataObjectByExternalIdOptions().includeDataSource());

        assertThat(id).isEqualTo("o1");
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT)).withRequestBody(equalToJson("""
                    {"operationName":"DataObjectByExternalId","variables":{
                      "fullname":"DB.DEFAULT","dataSourceId":"ds1","includeDataSource":true}}
                    """, true, true)));
    }

    @Test
    void getDataObjectIdByNameDoesNotIncludeTheDataSourceByDefault() {
        respondWithBody(
                byExternalId(
                        "{\"__typename\":\"DataObjectConnection\",\"edges\":[{\"node\":{\"__typename\":\"DataObject\",\"id\":\"o1\"}}]}"));

        client.dataObject().getDataObjectIdByName("DB.DEFAULT", "ds1");

        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.variables[?(@.includeDataSource == false)]")));
    }

    @Test
    void getDataObjectIdByNameReportsMissingDataSource() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.operationName", equalTo("DataObjectByExternalId")))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody(byExternalId("{\"__typename\":\"DataObjectConnection\",\"edges\":[]}"))));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.operationName", equalTo("GetDataSource")))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":{\"dataSource\":" + error("NotFoundError", "no such ds") + "}}")));

        assertThatThrownBy(() -> client.dataObject().getDataObjectIdByName("X", "missing-ds"))
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEqualTo("missing-ds");
                    assertThat(e.getServerMessage()).isEqualTo("no such ds");
                });
    }

    @Test
    void getDataObjectIdByNameReportsWrongCountWhenTheDataSourceExists() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.operationName", equalTo("DataObjectByExternalId")))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody(byExternalId("{\"__typename\":\"DataObjectConnection\",\"edges\":[]}"))));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.operationName", equalTo("GetDataSource")))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":{\"dataSource\":{\"__typename\":\"DataSource\",\"id\":\"ds1\"}}}")));

        assertThatThrownBy(() -> client.dataObject().getDataObjectIdByName("X", "ds1"))
                .isExactlyInstanceOf(DataAccessException.class)
                .hasMessage("expected 1 data object but got 0");
    }

    @Test
    void getDataObjectIdByNameFallsBackWhenTheDataSourceCheckFails() {
        server.stubFor(
                post(urlEqualTo(ENDPOINT))
                        .withRequestBody(matchingJsonPath("$.operationName", equalTo("DataObjectByExternalId")))
                        .willReturn(
                                aResponse()
                                        .withHeader("Content-Type", "application/json")
                                        .withBody(
                                                byExternalId(
                                                        "{\"__typename\":\"DataObjectConnection\",\"edges\":[{\"node\":null},{\"node\":null}]}"))));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.operationName", equalTo("GetDataSource")))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"errors\":[{\"message\":\"boom\"}],\"data\":null}")));

        assertThatThrownBy(() -> client.dataObject().getDataObjectIdByName("X", "ds1"))
                .isExactlyInstanceOf(DataAccessException.class)
                .hasMessage("expected 1 data object but got 2");
        verifyOperation("GetDataSource");
    }

    @Test
    void getDataObjectIdByNameMapsInvalidInput() {
        respondWithBody(byExternalId(error("InvalidInputError", "bad")));

        assertThatThrownBy(() -> client.dataObject().getDataObjectIdByName("X", "ds1"))
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void getDataObjectIdByNameMapsNotFound() {
        respondWithBody(byExternalId(error("NotFoundError", "gone")));

        assertThatThrownBy(() -> client.dataObject().getDataObjectIdByName("X", "ds1"))
                .isInstanceOfSatisfying(NotFoundException.class, e -> assertThat(e.getServerMessage())
                        .isEqualTo("gone"));
    }

    @Test
    void getDataObjectIdByNameMapsPermissionDenied() {
        respondWithBody(byExternalId(error("PermissionDeniedError", "nope")));

        assertThatThrownBy(() -> client.dataObject().getDataObjectIdByName("X", "ds1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for dataObjectByExternalId: nope");
    }

    @Test
    void getDataObjectIdByNameRejectsUnknownVariant() {
        respondWithBody("{\"data\":{\"dataObjects\":null}}");

        assertThatThrownBy(() -> client.dataObject().getDataObjectIdByName("X", "ds1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }
}
