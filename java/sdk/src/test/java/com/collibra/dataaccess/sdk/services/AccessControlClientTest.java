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
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.exception.UnknownTypeException;
import com.collibra.dataaccess.sdk.types.AccessControl;
import com.collibra.dataaccess.sdk.types.AccessControlAction;
import com.collibra.dataaccess.sdk.types.AccessControlFilterInput;
import com.collibra.dataaccess.sdk.types.AccessControlInput;
import com.collibra.dataaccess.sdk.types.AccessControlState;
import com.collibra.dataaccess.sdk.types.AccessControlWhoOrderByInput;
import com.collibra.dataaccess.sdk.types.AccessWhatOrderByInput;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.User;

class AccessControlClientTest extends WireMockSupport {
    private static final String AC = "{\"__typename\":\"AccessControl\",\"id\":\"ac1\",\"name\":\"My AC\","
            + "\"state\":\"Active\",\"action\":\"Grant\"}";

    private static String error(String type, String message) {
        return "{\"__typename\":\"%s\",\"message\":\"%s\"}".formatted(type, message);
    }

    private void verifyOperation(String operation, String variablesJson) {
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"%s\",\"variables\":%s}".formatted(operation, variablesJson),
                        true,
                        true)));
    }

    // ---- create

    @Test
    void createReturnsAccessControl() {
        respondWithData("{\"createAccessControl\": " + AC + "}");

        var input = new AccessControlInput();
        input.setName("My AC");
        var ac = client.accessControl().createAccessControl(input);

        assertThat(ac.getId()).isEqualTo("ac1");
        assertThat(ac.getState()).isEqualTo(AccessControlState.Active);
        assertThat(ac.getAction()).isEqualTo(AccessControlAction.Grant);
        verifyOperation("CreateAccessControl", "{\"ap\":{\"name\":\"My AC\"}}");
    }

    @Test
    void createUnwrapsAccessControlWithOptionalAccessRequests() {
        respondWithData("{\"createAccessControl\": {\"__typename\":\"AccessControlWithOptionalAccessRequests\","
                + "\"accessControl\": "
                + AC
                + "}}");

        assertThat(client.accessControl()
                        .createAccessControl(new AccessControlInput())
                        .getId())
                .isEqualTo("ac1");
    }

    @Test
    void createMapsPermissionDenied() {
        respondWithData("{\"createAccessControl\": " + error("PermissionDeniedError", "nope") + "}");

        assertThatThrownBy(() -> client.accessControl().createAccessControl(new AccessControlInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for createAccessControl: nope");
    }

    @Test
    void createMapsInvalidInput() {
        respondWithData("{\"createAccessControl\": " + error("InvalidInputError", "bad") + "}");

        assertThatThrownBy(() -> client.accessControl().createAccessControl(new AccessControlInput()))
                .isInstanceOfSatisfying(InvalidInputException.class, e -> assertThat(e.getServerMessage())
                        .isEqualTo("bad"));
    }

    @Test
    void createRejectsUnexpectedVariant() {
        respondWithData("{\"createAccessControl\": " + error("NotFoundError", "x") + "}");

        assertThatThrownBy(() -> client.accessControl().createAccessControl(new AccessControlInput()))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // ---- update

    @Test
    void updateSendsOverrideLocksFalseByDefault() {
        respondWithData("{\"updateAccessControl\": " + AC + "}");

        var ac = client.accessControl().updateAccessControl("ac1", new AccessControlInput());

        assertThat(ac.getName()).isEqualTo("My AC");
        verifyOperation("UpdateAccessControl", "{\"id\":\"ac1\",\"ap\":{},\"overrideLocks\":false}");
    }

    @Test
    void updateWithOverrideLocksOption() {
        respondWithData("{\"updateAccessControl\": " + AC + "}");

        client.accessControl()
                .updateAccessControl("ac1", new AccessControlInput(), UpdateAccessControlOptions.withOverrideLocks());

        verifyOperation("UpdateAccessControl", "{\"id\":\"ac1\",\"overrideLocks\":true}");
    }

    @Test
    void updateMapsErrors() {
        respondWithData("{\"updateAccessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() -> client.accessControl().updateAccessControl("ac1", new AccessControlInput()))
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEqualTo("ac1");
                    assertThat(e.getServerMessage()).isEqualTo("gone");
                });

        respondWithData("{\"updateAccessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() -> client.accessControl().updateAccessControl("ac1", new AccessControlInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for updateAccessControl: nope");

        respondWithData("{\"updateAccessControl\": " + error("InvalidInputError", "bad") + "}");
        assertThatThrownBy(() -> client.accessControl().updateAccessControl("ac1", new AccessControlInput()))
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void updateUnwrapsAccessControlWithOptionalAccessRequests() {
        respondWithData("{\"updateAccessControl\": {\"__typename\":\"AccessControlWithOptionalAccessRequests\","
                + "\"accessControl\": "
                + AC
                + "}}");

        assertThat(client.accessControl()
                        .updateAccessControl("ac1", new AccessControlInput())
                        .getId())
                .isEqualTo("ac1");
    }

    // ---- delete

    @Test
    void deleteSucceeds() {
        respondWithData("{\"deleteAccessControl\": " + AC + "}");

        client.accessControl().deleteAccessControl("ac1");

        verifyOperation("DeleteAccessControl", "{\"id\":\"ac1\",\"overrideLocks\":false}");
    }

    @Test
    void deleteWithOverrideLocks() {
        respondWithData("{\"deleteAccessControl\": " + AC + "}");

        client.accessControl()
                .deleteAccessControl(
                        "ac1",
                        UpdateAccessControlOptions.builder().overrideLocks().build());

        verifyOperation("DeleteAccessControl", "{\"id\":\"ac1\",\"overrideLocks\":true}");
    }

    @Test
    void deleteMapsErrors() {
        respondWithData("{\"deleteAccessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() -> client.accessControl().deleteAccessControl("ac1"))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("ac1");

        respondWithData("{\"deleteAccessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() -> client.accessControl().deleteAccessControl("ac1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for deleteAccessControl: nope");

        respondWithData("{\"deleteAccessControl\": " + error("InvalidInputError", "bad") + "}");
        assertThatThrownBy(() -> client.accessControl().deleteAccessControl("ac1"))
                .isInstanceOf(InvalidInputException.class);
    }

    // ---- activate / deactivate / get

    @Test
    void activateReturnsAccessControl() {
        respondWithData("{\"activateAccessControl\": " + AC + "}");

        assertThat(client.accessControl().activateAccessControl("ac1").getId()).isEqualTo("ac1");
        verifyOperation("ActivateAccessControl", "{\"id\":\"ac1\"}");
    }

    @Test
    void activateMapsErrors() {
        respondWithData("{\"activateAccessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() -> client.accessControl().activateAccessControl("ac1"))
                .isInstanceOf(NotFoundException.class);

        respondWithData("{\"activateAccessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() -> client.accessControl().activateAccessControl("ac1"))
                .hasMessage("permission denied for activateAccessControl: nope");

        respondWithData("{\"activateAccessControl\": " + error("InvalidInputError", "bad") + "}");
        assertThatThrownBy(() -> client.accessControl().activateAccessControl("ac1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void deactivateReturnsAccessControl() {
        respondWithData("{\"deactivateAccessControl\": " + AC + "}");

        assertThat(client.accessControl().deactivateAccessControl("ac1").getName())
                .isEqualTo("My AC");
        verifyOperation("DeactivateAccessControl", "{\"id\":\"ac1\"}");
    }

    @Test
    void deactivateMapsErrors() {
        respondWithData("{\"deactivateAccessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() -> client.accessControl().deactivateAccessControl("ac1"))
                .isInstanceOf(NotFoundException.class);

        respondWithData("{\"deactivateAccessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() -> client.accessControl().deactivateAccessControl("ac1"))
                .hasMessage("permission denied for deactivateAccessControl: nope");

        respondWithData("{\"deactivateAccessControl\": " + error("InvalidInputError", "bad") + "}");
        assertThatThrownBy(() -> client.accessControl().deactivateAccessControl("ac1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void getReturnsAccessControl() {
        respondWithData("{\"accessControl\": " + AC + "}");

        assertThat(client.accessControl().getAccessControl("ac1").getState()).isEqualTo(AccessControlState.Active);
        verifyOperation("GetAccessControl", "{\"id\":\"ac1\"}");
    }

    @Test
    void getMapsErrors() {
        respondWithData("{\"accessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() -> client.accessControl().getAccessControl("ac1")).isInstanceOf(NotFoundException.class);

        respondWithData("{\"accessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() -> client.accessControl().getAccessControl("ac1"))
                .hasMessage("permission denied for getAccessControl: nope");

        respondWithData("{\"accessControl\": " + error("InvalidInputError", "bad") + "}");
        assertThatThrownBy(() -> client.accessControl().getAccessControl("ac1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    // ---- list

    private static String connection(String type, String edges, boolean hasNext) {
        return "{\"__typename\":\"%s\",\"pageInfo\":{\"hasNextPage\":%s},\"edges\":[%s]}"
                .formatted(type, hasNext, edges);
    }

    private static String acEdge(String cursor, String id) {
        return "{\"cursor\":\"%s\",\"node\":{\"__typename\":\"AccessControl\",\"id\":\"%s\"}}".formatted(cursor, id);
    }

    @Test
    void listFollowsPagesAndSendsFilterAndOrder() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.variables[?(!@.after)]"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":{\"accessControls\":"
                                + connection(
                                        "AccessControlConnection", acEdge("c1", "a") + "," + acEdge("c2", "b"), true)
                                + "}}")));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.variables.after", equalTo("c2")))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withBody("{\"data\":{\"accessControls\":"
                                + connection("AccessControlConnection", acEdge("c3", "c"), false)
                                + "}}")));

        var filter = new AccessControlFilterInput();
        filter.setDataSource("ds1");
        var options = AccessControlListOptions.builder().filter(filter).build();

        List<String> ids = client.accessControl()
                .listAccessControls(options)
                .map(AccessControl::getId)
                .collect(Collectors.toList());

        assertThat(ids).containsExactly("a", "b", "c");
        verifyOperation("ListAccessControls", "{\"limit\":25,\"filter\":{\"dataSource\":\"ds1\"},\"after\":\"c2\"}");
    }

    @Test
    void listSkipsNullNodes() {
        respondWithData("{\"accessControls\":"
                + connection("AccessControlConnection", "{\"cursor\":\"c1\",\"node\":null}," + acEdge("c2", "b"), false)
                + "}");

        assertThat(client.accessControl().listAccessControls().map(AccessControl::getId))
                .containsExactly("b");
    }

    @Test
    void listMapsPermissionDeniedOnTerminalOperation() {
        respondWithData("{\"accessControls\": " + error("PermissionDeniedError", "nope") + "}");

        var stream = client.accessControl().listAccessControls();
        assertThatThrownBy(() -> stream.toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listAccessControls: nope");
    }

    @Test
    void listRejectsUnexpectedVariant() {
        respondWithData("{\"accessControls\": " + error("NotFoundError", "x") + "}");

        var stream = client.accessControl().listAccessControls();
        assertThatThrownBy(() -> stream.toList()).isInstanceOf(UnexpectedResponseException.class);
    }

    // ---- who list

    private static String whoItem(String cursor, String userName) {
        return ("{\"cursor\":\"%s\",\"node\":{\"type\":\"WhoGrant\",\"item\":"
                        + "{\"__typename\":\"User\",\"id\":\"u1\",\"name\":\"%s\",\"email\":\"%s@x.com\"}}}")
                .formatted(cursor, userName, userName);
    }

    private static String nested(String field, String value) {
        return "{\"accessControl\":{\"__typename\":\"AccessControl\",\"%s\":%s}}".formatted(field, value);
    }

    @Test
    void whoListReturnsItemsAndSendsOrder() {
        respondWithData(nested(
                "whoList",
                connection("AccessWhoItemConnection", whoItem("c1", "ann") + "," + whoItem("c2", "bob"), false)));

        var order = new AccessControlWhoOrderByInput();
        order.setName(Sort.Asc);
        var items = client.accessControl()
                .getAccessControlWhoList(
                        "ac1",
                        AccessControlWhoListOptions.builder().order(order).build())
                .toList();

        assertThat(items).hasSize(2);
        assertThat(items.get(0).getItem()).isInstanceOf(User.class);
        assertThat(((User) items.get(1).getItem()).getName()).isEqualTo("bob");
        verifyOperation("GetAccessControlWhoList", "{\"id\":\"ac1\",\"limit\":25,\"order\":[{\"name\":\"Asc\"}]}");
    }

    @Test
    void whoListMapsErrors() {
        respondWithData("{\"accessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() ->
                        client.accessControl().getAccessControlWhoList("ac1").toList())
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("ac1");

        respondWithData("{\"accessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() ->
                        client.accessControl().getAccessControlWhoList("ac1").toList())
                .hasMessage("permission denied for getAccessControlWhoList: nope");

        respondWithData(nested("whoList", error("PermissionDeniedError", "inner")));
        assertThatThrownBy(() ->
                        client.accessControl().getAccessControlWhoList("ac1").toList())
                .hasMessage("permission denied for getAccessControlWhoList: inner");

        respondWithData("{\"accessControl\": " + error("InvalidInputError", "bad") + "}");
        assertThatThrownBy(() ->
                        client.accessControl().getAccessControlWhoList("ac1").toList())
                .isInstanceOf(UnknownTypeException.class);
    }

    // ---- what data objects

    @Test
    void whatDataObjectListReturnsItems() {
        var item = "{\"cursor\":\"c1\",\"node\":{\"permissions\":[\"SELECT\"],"
                + "\"dataObject\":{\"__typename\":\"DataObject\",\"id\":\"d1\",\"fullName\":\"A.B\"}}}";
        respondWithData(nested("whatDataObjects", connection("AccessWhatDataObjectItemConnection", item, false)));

        var order = new AccessWhatOrderByInput();
        order.setName(Sort.Desc);
        var items = client.accessControl()
                .getAccessControlWhatDataObjectList(
                        "ac1",
                        AccessControlWhatListOptions.builder().order(order).build())
                .toList();

        assertThat(items).singleElement().satisfies(i -> assertThat(i.getPermissions())
                .contains("SELECT"));
        verifyOperation(
                "GetAccessControlWhatDataObjectList", "{\"id\":\"ac1\",\"limit\":25,\"order\":[{\"name\":\"Desc\"}]}");
    }

    @Test
    void whatDataObjectListMapsErrors() {
        respondWithData("{\"accessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatDataObjectList("ac1")
                        .toList())
                .isInstanceOf(NotFoundException.class);

        respondWithData(nested("whatDataObjects", error("PermissionDeniedError", "inner")));
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatDataObjectList("ac1")
                        .toList())
                .hasMessage("permission denied for getAccessControlWhatDataObjectList: inner");

        respondWithData("{\"accessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatDataObjectList("ac1")
                        .toList())
                .isInstanceOf(PermissionDeniedException.class);

        respondWithData("{\"accessControl\": " + error("InvalidInputError", "bad") + "}");
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatDataObjectList("ac1")
                        .toList())
                .isInstanceOf(UnknownTypeException.class);
    }

    // ---- what access controls

    @Test
    void whatAccessControlListReturnsItems() {
        var item = "{\"cursor\":\"c1\",\"node\":{\"accessControl\":{\"__typename\":\"AccessControl\","
                + "\"id\":\"ac2\"}}}";
        respondWithData(nested("whatAccessControls", connection("AccessWhatAccessControlItemConnection", item, false)));

        var items = client.accessControl()
                .getAccessControlWhatAccessControlList("ac1")
                .toList();

        assertThat(items)
                .singleElement()
                .satisfies(i -> assertThat(i.getAccessControl().getId()).isEqualTo("ac2"));
        verifyOperation("GetAccessControlWhatAccessControls", "{\"id\":\"ac1\",\"limit\":25}");
    }

    @Test
    void whatAccessControlListMapsErrors() {
        respondWithData(nested("whatAccessControls", error("PermissionDeniedError", "inner")));
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatAccessControlList("ac1")
                        .toList())
                .hasMessage("permission denied for getAccessControlWhatAccessControls: inner");

        respondWithData(nested("whatAccessControls", error("InvalidInputError", "bad")));
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatAccessControlList("ac1")
                        .toList())
                .isInstanceOf(InvalidInputException.class);

        respondWithData(nested("whatAccessControls", error("NotFoundError", "inner gone")));
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatAccessControlList("ac1")
                        .toList())
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEmpty());

        respondWithData("{\"accessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatAccessControlList("ac1")
                        .toList())
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ac1"));

        respondWithData("{\"accessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlWhatAccessControlList("ac1")
                        .toList())
                .hasMessage("permission denied for accessControl: nope");
    }

    // ---- abac what scope

    @Test
    void abacWhatScopeReturnsDataObjectsAndSendsVariables() {
        var item =
                "{\"cursor\":\"c1\",\"node\":{\"__typename\":\"DataObject\",\"id\":\"d1\"," + "\"fullName\":\"A.B\"}}";
        respondWithData(nested("whatAbacScope", connection("DataObjectConnection", item, false)));

        var items = client.accessControl()
                .getAccessControlAbacWhatScope(
                        "ac1",
                        "rule1",
                        AccessControlAbacWhatScopeListOptions.builder()
                                .search("B")
                                .build())
                .toList();

        assertThat(items).singleElement().satisfies(d -> assertThat(d.getId()).isEqualTo("d1"));
        verifyOperation(
                "ListAccessControlAbacWhatScope",
                "{\"id\":\"ac1\",\"abacRule\":\"rule1\",\"search\":\"B\",\"limit\":25}");
    }

    @Test
    void abacWhatScopeMapsErrors() {
        respondWithData(nested("whatAbacScope", error("PermissionDeniedError", "inner")));
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlAbacWhatScope("ac1", "r")
                        .toList())
                .hasMessage("permission denied for accessControlWhatAbacScopeList: inner");

        respondWithData("{\"accessControl\": " + error("PermissionDeniedError", "nope") + "}");
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlAbacWhatScope("ac1", "r")
                        .toList())
                .hasMessage("permission denied for accessControl: nope");

        respondWithData("{\"accessControl\": " + error("NotFoundError", "gone") + "}");
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlAbacWhatScope("ac1", "r")
                        .toList())
                .isInstanceOf(NotFoundException.class);

        respondWithData("{\"accessControl\": " + error("InvalidInputError", "bad") + "}");
        assertThatThrownBy(() -> client.accessControl()
                        .getAccessControlAbacWhatScope("ac1", "r")
                        .toList())
                .isInstanceOf(UnknownTypeException.class);
    }
}
