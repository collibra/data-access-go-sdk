package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import java.util.List;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.Sort;
import com.collibra.dataaccess.sdk.types.User;
import com.collibra.dataaccess.sdk.types.UserFilterInput;
import com.collibra.dataaccess.sdk.types.UserInput;
import com.collibra.dataaccess.sdk.types.UserOrderByInput;
import com.collibra.dataaccess.sdk.types.UserType;

class UserClientTest extends WireMockSupport {
    private static String user(String id) {
        return ("{\"__typename\": \"User\", \"id\": \"%s\", \"name\": \"N %s\","
                        + " \"email\": \"%s@x.com\", \"type\": \"Human\"}")
                .formatted(id, id, id);
    }

    private static String error(String field, String type) {
        return "{\"%s\": {\"__typename\": \"%s\", \"message\": \"msg\"}}".formatted(field, type);
    }

    private void assertRequest(String json) {
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT)).withRequestBody(equalToJson(json, true, true)));
    }

    @Test
    void getCurrentUser() {
        respondWithData("{\"currentUser\": " + user("u1") + "}");

        User current = client.user().getCurrentUser();

        assertThat(current.getId()).isEqualTo("u1");
        assertThat(current.getType()).isEqualTo(UserType.Human);
        assertRequest("{\"operationName\":\"CurrentUser\"}");
    }

    @Test
    void getUserReturnsUser() {
        respondWithData("{\"user\": " + user("u1") + "}");

        assertThat(client.user().getUser("u1").getEmail()).isEqualTo("u1@x.com");
        assertRequest("{\"operationName\":\"GetUser\",\"variables\":{\"id\":\"u1\"}}");
    }

    @Test
    void getUserMapsErrors() {
        respondWithData(error("user", "NotFoundError"));
        assertThatThrownBy(() -> client.user().getUser("u1")).isInstanceOfSatisfying(NotFoundException.class, e -> {
            assertThat(e.getId()).isEqualTo("u1");
            assertThat(e.getServerMessage()).isEqualTo("msg");
        });

        respondWithData(error("user", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.user().getUser("u1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for getUser: msg");

        respondWithData(error("user", "InvalidInputError"));
        assertThatThrownBy(() -> client.user().getUser("u1")).isInstanceOf(InvalidInputException.class);

        respondWithData("{\"user\": null}");
        assertThatThrownBy(() -> client.user().getUser("u1")).isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void getUserByEmailReturnsUser() {
        respondWithData("{\"userByEmail\": " + user("u1") + "}");

        assertThat(client.user().getUserByEmail("u1@x.com").getId()).isEqualTo("u1");
        assertRequest("{\"operationName\":\"GetUserByEmail\",\"variables\":{\"email\":\"u1@x.com\"}}");
    }

    @Test
    void getUserByEmailIsNotFoundWhenNull() {
        respondWithData("{\"userByEmail\": null}");

        assertThatThrownBy(() -> client.user().getUserByEmail("a@b.c"))
                .isInstanceOfSatisfying(NotFoundException.class, e -> {
                    assertThat(e.getId()).isEqualTo("a@b.c");
                    assertThat(e.getType()).isEqualTo("user");
                    assertThat(e.getServerMessage()).isEqualTo("No user found for the given email address.");
                });
    }

    @Test
    void getUserByEmailMapsErrors() {
        respondWithData(error("userByEmail", "NotFoundError"));
        assertThatThrownBy(() -> client.user().getUserByEmail("a@b.c"))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("a@b.c"));

        respondWithData(error("userByEmail", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.user().getUserByEmail("a@b.c"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for getUserByEmail: msg");

        respondWithData(error("userByEmail", "InvalidInputError"));
        assertThatThrownBy(() -> client.user().getUserByEmail("a@b.c")).isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void createUserReturnsUser() {
        respondWithData("{\"createUser\": " + user("u1") + "}");
        var input = UserInput.newBuilder()
                .name("N")
                .email("e@x.com")
                .type(UserType.Human)
                .build();

        assertThat(client.user().createUser(input).getId()).isEqualTo("u1");
        assertRequest("{\"operationName\":\"CreateUser\",\"variables\":{\"input\":"
                + "{\"name\":\"N\",\"email\":\"e@x.com\",\"type\":\"Human\"}}}");
    }

    @Test
    void createUserMapsErrors() {
        respondWithData(error("createUser", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.user().createUser(new UserInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for createUser: msg");

        respondWithData(error("createUser", "NotFoundError"));
        assertThatThrownBy(() -> client.user().createUser(new UserInput())).isInstanceOf(NotFoundException.class);

        respondWithData(error("createUser", "InvalidInputError"));
        assertThatThrownBy(() -> client.user().createUser(new UserInput()))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void updateUserReturnsUserAndSendsUId() {
        respondWithData("{\"updateUser\": " + user("u1") + "}");
        var input = UserInput.newBuilder().name("New").build();

        assertThat(client.user().updateUser("u1", input).getId()).isEqualTo("u1");
        assertRequest(
                "{\"operationName\":\"UpdateUser\",\"variables\":{\"uId\":\"u1\"," + "\"input\":{\"name\":\"New\"}}}");
    }

    @Test
    void updateUserMapsErrors() {
        respondWithData(error("updateUser", "NotFoundError"));
        assertThatThrownBy(() -> client.user().updateUser("u1", new UserInput()))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("u1"));

        respondWithData(error("updateUser", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.user().updateUser("u1", new UserInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for updateUser: msg");

        respondWithData(error("updateUser", "InvalidInputError"));
        assertThatThrownBy(() -> client.user().updateUser("u1", new UserInput()))
                .isInstanceOf(UnexpectedResponseException.class)
                .hasMessageContaining("unexpected result type");
    }

    private static String connection(boolean hasNext, String... users) {
        var edges = new StringBuilder();
        for (int i = 0; i < users.length; i++) {
            edges.append(i == 0 ? "" : ",");
            edges.append(
                    "{\"__typename\":\"UserEdge\",\"cursor\":\"c%s\",\"node\":%s}".formatted(users[i], user(users[i])));
        }
        return ("{\"users\": {\"__typename\": \"UserConnection\", \"pageInfo\":"
                        + " {\"__typename\": \"PageInfo\", \"hasNextPage\": %s}, \"edges\": [%s]}}")
                .formatted(hasNext, edges);
    }

    @Test
    void listUsersFollowsCursorsAndSendsOptions() {
        server.stubFor(com.github.tomakehurst.wiremock.client.WireMock.post(urlEqualTo(ENDPOINT))
                .willReturn(com.github.tomakehurst.wiremock.client.WireMock.aResponse()
                        .withBody("{\"data\":" + connection(true, "u1", "u2") + "}")));
        server.stubFor(com.github.tomakehurst.wiremock.client.WireMock.post(urlEqualTo(ENDPOINT))
                .withRequestBody(com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath(
                        "$.variables.after", com.github.tomakehurst.wiremock.client.WireMock.equalTo("cu2")))
                .willReturn(com.github.tomakehurst.wiremock.client.WireMock.aResponse()
                        .withBody("{\"data\":" + connection(false, "u3") + "}")));
        var filter = new UserFilterInput();
        filter.setSearch("x");
        var order = new UserOrderByInput();
        order.setName(Sort.Asc);

        List<User> users = client.user()
                .listUsers(UserListOptions.create().filter(filter).order(order))
                .toList();

        assertThat(users).extracting(User::getId).containsExactly("u1", "u2", "u3");
        assertRequest("{\"operationName\":\"ListUsers\",\"variables\":{\"limit\":25,\"after\":\"cu2\","
                + "\"filter\":{\"search\":\"x\"},\"order\":[{\"name\":\"Asc\"}]}}");
    }

    @Test
    void listUsersWithoutOptionsOmitsFilterAndOrder() {
        respondWithData(connection(false, "u1"));

        assertThat(client.user().listUsers().toList()).hasSize(1);
        assertRequest("{\"operationName\":\"ListUsers\",\"variables\":{\"limit\":25}}");
    }

    @Test
    void listUsersMapsErrorsOnTerminalOperation() {
        respondWithData(error("users", "InvalidInputError"));
        var stream = client.user().listUsers();
        assertThatThrownBy(stream::toList).isInstanceOf(InvalidInputException.class);

        respondWithData(error("users", "NotFoundError"));
        assertThatThrownBy(() -> client.user().listUsers().toList()).isInstanceOf(NotFoundException.class);

        respondWithData(error("users", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.user().listUsers().toList())
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for listUsers: msg");

        respondWithData("{\"users\": null}");
        assertThatThrownBy(() -> client.user().listUsers().toList()).isInstanceOf(UnexpectedResponseException.class);
    }
}
