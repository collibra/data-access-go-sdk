package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import static com.github.tomakehurst.wiremock.client.WireMock.equalToJson;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;

import java.util.UUID;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.types.ImportCommands;
import com.collibra.dataaccess.sdk.types.StartImportFlowInput;

class ImporterClientTest extends WireMockSupport {
    private static final UUID FLOW = UUID.fromString("11111111-2222-3333-4444-555555555555");
    private static final String SUBTASK = "{\"__typename\":\"Subtask\",\"jobId\":\"j1\",\"subtaskId\":\"s1\","
            + "\"flowId\":\"11111111-2222-3333-4444-555555555555\"}";

    private void verifyRequest(String operation, String variablesJson) {
        server.verify(postRequestedFor(urlEqualTo(ENDPOINT))
                .withRequestBody(equalToJson(
                        "{\"operationName\":\"%s\",\"variables\":%s}".formatted(operation, variablesJson),
                        true,
                        true)));
    }

    @Test
    void startImportFlowReturnsSubtask() {
        respondWithData("{\"startImportFlow\": " + SUBTASK + "}");
        var input = new StartImportFlowInput();
        input.setJobId("j1");

        var subtask = client.importer().startImportFlow(input);

        assertThat(subtask.getFlowId()).isEqualTo(FLOW);
        verifyRequest("StartImportFlow", "{\"input\":{\"jobId\":\"j1\"}}");
    }

    @Test
    void startImportFlowMapsErrors() {
        var input = new StartImportFlowInput();
        respondWithData("{\"startImportFlow\":{\"__typename\":\"PermissionDeniedError\",\"message\":\"no\"}}");
        assertThatThrownBy(() -> client.importer().startImportFlow(input))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for startImportFlow: no");

        respondWithData("{\"startImportFlow\":{\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}");
        assertThatThrownBy(() -> client.importer().startImportFlow(input)).isInstanceOf(NotFoundException.class);

        respondWithData("{\"startImportFlow\":{\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}");
        assertThatThrownBy(() -> client.importer().startImportFlow(input)).isInstanceOf(InvalidInputException.class);
    }

    @Test
    void importHeartbeatReturnsSubtask() {
        respondWithData("{\"dataFetchingHeartbeat\": " + SUBTASK + "}");

        assertThat(client.importer().importHeartbeat(FLOW).getSubtaskId()).isEqualTo("s1");
        verifyRequest("ImportHeartbeat", "{\"flowId\":\"" + FLOW + "\"}");
    }

    @Test
    void importHeartbeatMapsErrors() {
        respondWithData("{\"dataFetchingHeartbeat\":{\"__typename\":\"PermissionDeniedError\",\"message\":\"no\"}}");
        assertThatThrownBy(() -> client.importer().importHeartbeat(FLOW))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for importHeartbeat: no");

        respondWithData("{\"dataFetchingHeartbeat\":{\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}");
        assertThatThrownBy(() -> client.importer().importHeartbeat(FLOW)).isInstanceOf(NotFoundException.class);

        // The Go client does not map InvalidInputError for heartbeats either.
        respondWithData("{\"dataFetchingHeartbeat\":{\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}");
        assertThatThrownBy(() -> client.importer().importHeartbeat(FLOW))
                .isInstanceOf(UnexpectedResponseException.class);
    }

    @Test
    void finishImportFlowSendsEmptyOptionsByDefault() {
        respondWithData("{\"finishImportFlow\": true}");

        client.importer().finishImportFlow(FLOW);

        verifyRequest("FinishImportFlow", "{\"flowId\":\"" + FLOW + "\",\"options\":{}}");
    }

    @Test
    void finishImportFlowSendsSkipCleanup() {
        respondWithData("{\"finishImportFlow\": true}");

        client.importer().finishImportFlow(FLOW, FinishImportFlowOptions.withSkipCleanup(true));

        verifyRequest("FinishImportFlow", "{\"flowId\":\"" + FLOW + "\",\"options\":{\"skipCleanup\":true}}");
    }

    @Test
    void submitImportObjectsReturnsCount() {
        respondWithData("{\"submitImportObjects\":{\"__typename\":\"SubmittedCommands\",\"submitted\":3}}");
        var input = new ImportCommands();
        input.setFlowId(FLOW);

        assertThat(client.importer().submitImportObjects(input).getSubmitted()).isEqualTo(3);
        verifyRequest("SubmitImportObjects", "{\"input\":{\"flowId\":\"" + FLOW + "\"}}");
    }

    @Test
    void submitImportObjectsMapsErrors() {
        var input = new ImportCommands();
        respondWithData("{\"submitImportObjects\":{\"__typename\":\"PermissionDeniedError\",\"message\":\"no\"}}");
        assertThatThrownBy(() -> client.importer().submitImportObjects(input))
                .isInstanceOf(PermissionDeniedException.class)
                .hasMessage("permission denied for submitImportObjects: no");

        respondWithData("{\"submitImportObjects\":{\"__typename\":\"NotFoundError\",\"message\":\"gone\"}}");
        assertThatThrownBy(() -> client.importer().submitImportObjects(input)).isInstanceOf(NotFoundException.class);

        respondWithData("{\"submitImportObjects\":{\"__typename\":\"InvalidInputError\",\"message\":\"bad\"}}");
        assertThatThrownBy(() -> client.importer().submitImportObjects(input))
                .isInstanceOf(InvalidInputException.class);
    }

    @Test
    void supportedAgentVersionReturnsVersions() {
        respondWithData("{\"supportedAgentVersion\":{\"__typename\":\"SupportedCLIVersion\","
                + "\"supportedVersions\":\">=1.0\","
                + "\"deprecatedVersions\":{\"deprecatedVersions\":\"<1.0\",\"msg\":\"old\"}}}");

        var version = client.importer().supportedAgentVersion();

        assertThat(version.getSupportedVersions()).isEqualTo(">=1.0");
        assertThat(version.getDeprecatedVersions().getMsg()).isEqualTo("old");
        verifyRequest("GetSupportedAgentVersion", "{}");
    }
}
