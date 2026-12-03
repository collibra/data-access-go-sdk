package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.GrantCategoryInput;

class GrantCategoryClientTest extends WireMockSupport {
    private static final String CATEGORY = """
      {"__typename": "GrantCategory", "id": "gc1", "name": "Cat", "description": "d", "icon": "i",
       "canCreate": true, "allowDuplicateNames": false}
      """;

    private static String error(String field, String type) {
        return "{\"%s\": {\"__typename\": \"%s\", \"message\": \"msg\"}}".formatted(field, type);
    }

    @Test
    void createReturnsCategory() {
        respondWithData("{\"createGrantCategory\": " + CATEGORY + "}");
        var input = new GrantCategoryInput();
        input.setName("Cat");

        var created = client.grantCategory().createGrantCategory(input);

        assertThat(created.getId()).isEqualTo("gc1");
        assertThat(created.getName()).isEqualTo("Cat");
        assertThat(created.getCanCreate()).isTrue();
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"CreateGrantCategory\"," + "\"variables\":{\"input\":{\"name\":\"Cat\"}}}",
                        true,
                        true)));
    }

    @Test
    void createMapsErrors() {
        respondWithData(error("createGrantCategory", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.grantCategory().createGrantCategory(new GrantCategoryInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for createGrantCategory: msg");

        respondWithData(error("createGrantCategory", "NotFoundError"));
        assertThatThrownBy(() -> client.grantCategory().createGrantCategory(new GrantCategoryInput()))
                .isInstanceOf(NotFoundException.class);

        respondWithData(error("createGrantCategory", "InvalidInputError"));
        assertThatThrownBy(() -> client.grantCategory().createGrantCategory(new GrantCategoryInput()))
                .isInstanceOf(InvalidInputException.class)
                .hasMessage("invalid input: msg");
    }

    @Test
    void createRejectsUnknownVariant() {
        respondWithData("{\"createGrantCategory\": null}");
        assertThatThrownBy(() -> client.grantCategory().createGrantCategory(new GrantCategoryInput()))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void updateReturnsCategoryAndSendsId() {
        respondWithData("{\"updateGrantCategory\": " + CATEGORY + "}");

        var updated = client.grantCategory().updateGrantCategory("gc1", new GrantCategoryInput());

        assertThat(updated.getId()).isEqualTo("gc1");
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"UpdateGrantCategory\",\"variables\":{\"id\":\"gc1\"}}", true, true)));
    }

    @Test
    void updateMapsErrors() {
        respondWithData(error("updateGrantCategory", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.grantCategory().updateGrantCategory("gc1", new GrantCategoryInput()))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for updateGrantCategory: msg");

        respondWithData(error("updateGrantCategory", "NotFoundError"));
        assertThatThrownBy(() -> client.grantCategory().updateGrantCategory("gc1", new GrantCategoryInput()))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("gc1"));

        respondWithData(error("updateGrantCategory", "InvalidInputError"));
        assertThatThrownBy(() -> client.grantCategory().updateGrantCategory("gc1", new GrantCategoryInput()))
                .isInstanceOf(InvalidInputException.class);

        respondWithData("{\"updateGrantCategory\": null}");
        assertThatThrownBy(() -> client.grantCategory().updateGrantCategory("gc1", new GrantCategoryInput()))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void deleteSucceeds() {
        respondWithData("{\"deleteGrantCategory\": {\"__typename\": \"DeleteGrantCategory\", \"success\": true}}");

        client.grantCategory().deleteGrantCategory("gc1");

        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"DeleteGrantCategory\",\"variables\":{\"id\":\"gc1\"}}", true, true)));
    }

    @Test
    void deleteFailsWhenNotSuccessful() {
        respondWithData("{\"deleteGrantCategory\": {\"__typename\": \"DeleteGrantCategory\", \"success\": false}}");

        assertThatThrownBy(() -> client.grantCategory().deleteGrantCategory("gc1"))
                .isInstanceOf(ClientException.class)
                .hasMessage("client error: deleteGrantCategory failed");
    }

    @Test
    void deleteMapsErrors() {
        respondWithData(error("deleteGrantCategory", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.grantCategory().deleteGrantCategory("gc1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for deleteGrantCategory: msg");

        respondWithData(error("deleteGrantCategory", "NotFoundError"));
        assertThatThrownBy(() -> client.grantCategory().deleteGrantCategory("gc1"))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("gc1"));

        respondWithData(error("deleteGrantCategory", "InvalidInputError"));
        assertThatThrownBy(() -> client.grantCategory().deleteGrantCategory("gc1"))
                .isInstanceOf(InvalidInputException.class);

        respondWithData("{\"deleteGrantCategory\": null}");
        assertThatThrownBy(() -> client.grantCategory().deleteGrantCategory("gc1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void getReturnsCategory() {
        respondWithData("{\"grantCategory\": " + CATEGORY + "}");

        var category = client.grantCategory().getGrantCategory("gc1");

        assertThat(category.getName()).isEqualTo("Cat");
        assertThat(category.getIcon()).isEqualTo("i");
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"GetGrantCategory\",\"variables\":{\"id\":\"gc1\"}}", true, true)));
    }

    @Test
    void getMapsErrors() {
        respondWithData(error("grantCategory", "PermissionDeniedError"));
        assertThatThrownBy(() -> client.grantCategory().getGrantCategory("gc1"))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for getGrantCategory: msg");

        respondWithData(error("grantCategory", "NotFoundError"));
        assertThatThrownBy(() -> client.grantCategory().getGrantCategory("gc1"))
                .isInstanceOfSatisfying(
                        NotFoundException.class, e -> assertThat(e.getId()).isEqualTo("gc1"));

        respondWithData(error("grantCategory", "InvalidInputError"));
        assertThatThrownBy(() -> client.grantCategory().getGrantCategory("gc1"))
                .isInstanceOf(InvalidInputException.class);

        respondWithData("{\"grantCategory\": null}");
        assertThatThrownBy(() -> client.grantCategory().getGrantCategory("gc1"))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void listReturnsAllCategories() {
        respondWithData("{\"grantCategories\": [" + CATEGORY + ", " + CATEGORY.replace("gc1", "gc2") + "]}");

        var categories = client.grantCategory().listGrantCategories();

        assertThat(categories).extracting("id").containsExactly("gc1", "gc2");
    }

    @Test
    void listReturnsEmptyWhenThereAreNone() {
        respondWithData("{\"grantCategories\": []}");

        assertThat(client.grantCategory().listGrantCategories()).isEmpty();
    }
}
