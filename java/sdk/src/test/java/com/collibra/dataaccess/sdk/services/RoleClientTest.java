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
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.DataSource;
import com.collibra.dataaccess.sdk.types.RoleAssignment;
import com.collibra.dataaccess.sdk.types.RoleAssignmentFilterInput;
import com.collibra.dataaccess.sdk.types.RoleAssignmentOrderInput;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.User;

class RoleClientTest extends WireMockSupport {
    private static final String ROLE =
            "{\"__typename\":\"Role\",\"id\":\"r1\",\"name\":\"Owner\",\"description\":\"d\"}";

    private static String assignment(String id) {
        return ("{\"__typename\":\"RoleAssignment\",\"id\":\"%s\",\"role\":%s,"
                        + "\"on\":{\"__typename\":\"DataSource\",\"id\":\"ds1\"},"
                        + "\"to\":{\"__typename\":\"User\",\"id\":\"u1\"}}")
                .formatted(id, ROLE);
    }

    private static String connection(boolean hasNext, String... ids) {
        var edges = new StringBuilder();
        for (int i = 0; i < ids.length; i++) {
            edges.append(i == 0 ? "" : ",");
            edges.append("{\"__typename\":\"RoleAssignmentEdge\",\"cursor\":\"c%s\",\"node\":%s}"
                    .formatted(ids[i], assignment(ids[i])));
        }
        return ("{\"__typename\":\"RoleAssignmentConnection\",\"pageInfo\":"
                        + "{\"__typename\":\"PageInfo\",\"hasNextPage\":%s},\"edges\":[%s]}")
                .formatted(hasNext, edges);
    }

    private static String error(String type) {
        return "{\"__typename\":\"%s\",\"message\":\"msg\"}".formatted(type);
    }

    private void assertRequest(String json) {
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT)).withRequestBody(equalToJson(json, true, true)));
    }

    @Test
    void getRole() {
        respondWithData("{\"role\": " + ROLE + "}");

        var role = client.role().getRole("r1");

        assertThat(role.getId()).isEqualTo("r1");
        assertThat(role.getName()).isEqualTo("Owner");
        assertRequest("{\"operationName\":\"GetRole\",\"variables\":{\"id\":\"r1\"}}");
    }

    @Test
    void listRoleAssignmentsFollowsCursorsAndSendsOptions() {
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .willReturn(
                        aResponse().withBody("{\"data\":{\"roleAssignments\":" + connection(true, "a1", "a2") + "}}")));
        server.stubFor(post(urlEqualTo(ENDPOINT))
                .withRequestBody(matchingJsonPath("$.variables.after", equalTo("ca2")))
                .willReturn(aResponse().withBody("{\"data\":{\"roleAssignments\":" + connection(false, "a3") + "}}")));
        var filter = new RoleAssignmentFilterInput();
        filter.setRole("r1");
        var order = new RoleAssignmentOrderInput();
        order.setUserName(Sort.Asc);

        List<RoleAssignment> result = client.role()
                .listRoleAssignments(
                        RoleAssignmentListOptions.create().filter(filter).order(order))
                .toList();

        assertThat(result).extracting(RoleAssignment::getId).containsExactly("a1", "a2", "a3");
        assertThat(result.get(0).getRole().getName()).isEqualTo("Owner");
        assertThat(result.get(0).getTo())
                .isInstanceOfSatisfying(User.class, u -> assertThat(u.getId()).isEqualTo("u1"));
        assertThat(result.get(0).getOn()).isInstanceOfSatisfying(DataSource.class, d -> assertThat(d.getId())
                .isEqualTo("ds1"));
        assertRequest("{\"operationName\":\"ListRoleAssignments\",\"variables\":{\"limit\":25,"
                + "\"after\":\"ca2\",\"filter\":{\"role\":\"r1\"},\"order\":[{\"userName\":\"Asc\"}]}}");
    }

    @Test
    void listRoleAssignmentsWithoutOptions() {
        respondWithData("{\"roleAssignments\":" + connection(false, "a1") + "}");

        assertThat(client.role().listRoleAssignments().toList()).hasSize(1);
        assertRequest("{\"operationName\":\"ListRoleAssignments\",\"variables\":{\"limit\":25}}");
    }

    @Test
    void listRoleAssignmentsMapsErrors() {
        assertListErrors("roleAssignments", () -> client.role().listRoleAssignments());
    }

    @Test
    void listOnDataObject() {
        respondWithData(
                "{\"dataObject\":{\"__typename\":\"DataObject\",\"roleAssignments\":" + connection(false, "a1") + "}}");

        var result = client.role().listRoleAssignmentsOnDataObject("do1").toList();

        assertThat(result).extracting(RoleAssignment::getId).containsExactly("a1");
        assertRequest("{\"operationName\":\"ListRoleAssignmentsOnDataObject\",\"variables\":{\"doId\":\"do1\"}}");
    }

    @Test
    void listOnDataObjectMapsErrors() {
        assertErrorsWrapped(
                "dataObject",
                "DataObject",
                () -> client.role().listRoleAssignmentsOnDataObject("do1"),
                "do1",
                "listRoleAssignmentsOnDataObject",
                true);
    }

    @Test
    void listOnDataSource() {
        respondWithData(
                "{\"dataSource\":{\"__typename\":\"DataSource\",\"roleAssignments\":" + connection(false, "a1") + "}}");

        var result = client.role().listRoleAssignmentsOnDataSource("ds1").toList();

        assertThat(result).extracting(RoleAssignment::getId).containsExactly("a1");
        assertRequest("{\"operationName\":\"ListRoleAssignmentsOnDataSource\",\"variables\":{\"dsId\":\"ds1\"}}");
    }

    @Test
    void listOnDataSourceMapsErrors() {
        respondWithData(
                "{\"dataSource\":{\"__typename\":\"DataSource\",\"roleAssignments\":" + error("NotFoundError") + "}}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnDataSource("ds1").toList())
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEqualTo("ds1");
                    assertThat(e.getType()).isEqualTo("DataSource");
                });

        respondWithData("{\"dataSource\":{\"__typename\":\"DataSource\",\"roleAssignments\":"
                + error("PermissionDeniedError")
                + "}}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnDataSource("ds1").toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listRoleAssignmentsOnDataSource: msg");

        respondWithData("{\"dataSource\":{\"__typename\":\"DataSource\",\"roleAssignments\":"
                + error("InvalidInputError")
                + "}}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnDataSource("ds1").toList())
                .isInstanceOf(UnexpectedResponseException.class);

        respondWithData("{\"dataSource\":" + error("PermissionDeniedError") + "}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnDataSource("ds1").toList())
                .isInstanceOf(PermissionDeniedException.class);

        respondWithData("{\"dataSource\":" + error("NotFoundError") + "}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnDataSource("ds1").toList())
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ds1"));

        respondWithData("{\"dataSource\":" + error("InvalidInputError") + "}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnDataSource("ds1").toList())
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void listOnAccessControl() {
        respondWithData("{\"accessControl\":{\"__typename\":\"AccessControl\",\"roleAssignments\":"
                + connection(false, "a1")
                + "}}");

        var result = client.role().listRoleAssignmentsOnAccessControl("ac1").toList();

        assertThat(result).extracting(RoleAssignment::getId).containsExactly("a1");
        assertRequest("{\"operationName\":\"ListRoleAssignmentsOnAccessControl\",\"variables\":{\"apId\":\"ac1\"}}");
    }

    @Test
    void listOnAccessControlMapsErrors() {
        respondWithData("{\"accessControl\":" + error("PermissionDeniedError") + "}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnAccessControl("ac1").toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listRoleAssignmentsOnAccessControl: msg");

        respondWithData("{\"accessControl\":" + error("NotFoundError") + "}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnAccessControl("ac1").toList())
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("ac1"));

        respondWithData("{\"accessControl\":" + error("InvalidInputError") + "}");
        assertThatThrownBy(() ->
                        client.role().listRoleAssignmentsOnAccessControl("ac1").toList())
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void listOnUser() {
        respondWithData("{\"user\":{\"__typename\":\"User\",\"roleAssignments\":" + connection(false, "a1") + "}}");

        var result = client.role().listRoleAssignmentsOnUser("u1").toList();

        assertThat(result).extracting(RoleAssignment::getId).containsExactly("a1");
        assertRequest("{\"operationName\":\"ListRoleAssignmentsOnUser\",\"variables\":{\"userId\":\"u1\"}}");
    }

    @Test
    void listOnUserMapsErrors() {
        respondWithData("{\"user\":" + error("PermissionDeniedError") + "}");
        assertThatThrownBy(() -> client.role().listRoleAssignmentsOnUser("u1").toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listRoleAssignmentsOnUser: msg");

        respondWithData("{\"user\":" + error("NotFoundError") + "}");
        assertThatThrownBy(() -> client.role().listRoleAssignmentsOnUser("u1").toList())
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("u1"));

        respondWithData("{\"user\":" + error("InvalidInputError") + "}");
        assertThatThrownBy(() -> client.role().listRoleAssignmentsOnUser("u1").toList())
                .isInstanceOf(InvalidInputException.class);

        respondWithData("{\"user\":{\"__typename\":\"User\",\"roleAssignments\":" + error("InvalidInputError") + "}}");
        assertThatThrownBy(() -> client.role().listRoleAssignmentsOnUser("u1").toList())
                .isInstanceOf(UnexpectedResponseException.class);

        respondWithData("{\"user\": null}");
        assertThatThrownBy(() -> client.role().listRoleAssignmentsOnUser("u1").toList())
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void updateAssigneesOnDataObject() {
        respondWithData("{\"updateRoleAssigneesOnDataObject\": " + ROLE + "}");

        var role = client.role().updateRoleAssigneesOnDataObject("do1", "r1", "u1", "u2");

        assertThat(role.getId()).isEqualTo("r1");
        assertRequest("{\"operationName\":\"UpdateRoleAssigneesOnDataObject\",\"variables\":{\"doId\":\"do1\","
                + "\"roleID\":\"r1\",\"assignees\":[\"u1\",\"u2\"]}}");
    }

    @Test
    void updateAssigneesOnDataSource() {
        respondWithData("{\"updateRoleAssigneesOnDataSource\": " + ROLE + "}");

        var role = client.role().updateRoleAssigneesOnDataSource("ds1", "r1", "u1");

        assertThat(role.getName()).isEqualTo("Owner");
        assertRequest("{\"operationName\":\"UpdateRoleAssigneesOnDataSource\",\"variables\":{\"dsId\":\"ds1\","
                + "\"roleID\":\"r1\",\"assignees\":[\"u1\"]}}");
    }

    @Test
    void updateAssigneesOnAccessControl() {
        respondWithData("{\"updateRoleAssigneesOnAccessControl\": " + ROLE + "}");

        var role = client.role().updateRoleAssigneesOnAccessControl("ac1", "r1");

        assertThat(role.getId()).isEqualTo("r1");
        assertRequest("{\"operationName\":\"UpdateRoleAssigneesOnAccessControl\",\"variables\":{\"apId\":\"ac1\","
                + "\"roleID\":\"r1\",\"assignees\":[]}}");
    }

    @Test
    void updateAssigneesMapsErrors() {
        checkUpdateErrors("updateRoleAssigneesOnDataObject", () -> client.role()
                .updateRoleAssigneesOnDataObject("x", "r1", "u1"));
        checkUpdateErrors("updateRoleAssigneesOnDataSource", () -> client.role()
                .updateRoleAssigneesOnDataSource("x", "r1", "u1"));
        checkUpdateErrors("updateRoleAssigneesOnAccessControl", () -> client.role()
                .updateRoleAssigneesOnAccessControl("x", "r1", "u1"));
    }

    private void checkUpdateErrors(String field, Runnable call) {
        respondWithData("{\"%s\": %s}".formatted(field, error("PermissionDeniedError")));
        assertThatThrownBy(call::run)
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for %s: msg".formatted(field));

        respondWithData("{\"%s\": %s}".formatted(field, error("NotFoundError")));
        assertThatThrownBy(call::run).isInstanceOfSatisfying(NotFoundException.class, e -> assertThat(e.getId())
                .isEqualTo("x"));

        respondWithData("{\"%s\": %s}".formatted(field, error("InvalidInputError")));
        assertThatThrownBy(call::run).isInstanceOf(UnexpectedResponseException.class);

        respondWithData("{\"%s\": null}".formatted(field));
        assertThatThrownBy(call::run).isInstanceOf(UnexpectedResponseException.class);
    }

    private void assertListErrors(String field, java.util.function.Supplier<Stream<?>> call) {
        respondWithData("{\"%s\": %s}".formatted(field, error("InvalidInputError")));
        assertThatThrownBy(() -> call.get().toList()).isInstanceOf(InvalidInputException.class);

        respondWithData("{\"%s\": %s}".formatted(field, error("NotFoundError")));
        assertThatThrownBy(() -> call.get().toList())
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEmpty());

        respondWithData("{\"%s\": %s}".formatted(field, error("PermissionDeniedError")));
        assertThatThrownBy(() -> call.get().toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listRoleAssignments: msg");

        respondWithData("{\"%s\": null}".formatted(field));
        assertThatThrownBy(() -> call.get().toList()).isInstanceOf(UnexpectedResponseException.class);
    }

    private void assertErrorsWrapped(
            String field,
            String parentType,
            java.util.function.Supplier<Stream<?>> call,
            String id,
            String operation,
            boolean invalidInput) {
        String prefix = "{\"%s\":{\"__typename\":\"%s\",\"roleAssignments\":".formatted(field, parentType);
        respondWithData(prefix + error("NotFoundError") + "}}");
        assertThatThrownBy(() -> call.get().toList())
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo(id));

        respondWithData(prefix + error("PermissionDeniedError") + "}}");
        assertThatThrownBy(() -> call.get().toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for %s: msg".formatted(operation));

        if (invalidInput) {
            respondWithData(prefix + error("InvalidInputError") + "}}");
            assertThatThrownBy(() -> call.get().toList()).isInstanceOf(InvalidInputException.class);
        }

        respondWithData("{\"%s\": null}".formatted(field));
        assertThatThrownBy(() -> call.get().toList()).isInstanceOf(UnexpectedResponseException.class);
    }
}
