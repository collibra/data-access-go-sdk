package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.CollibraClient;
import com.collibra.dataaccess.sdk.E2eSupport;
import com.collibra.dataaccess.sdk.types.SyncJobForEdgeDataSourceInput;

/** End-to-end test of {@link SiteService}, ported from the Go site test suite. */
@Tag("e2e")
class SiteServiceE2eTest {
    private static CollibraClient sdkClient;
    private static SiteService siteClient;
    private static UUID siteId;
    private static String dataSourceId;

    @BeforeAll
    static void setUp() {
        sdkClient = E2eSupport.createClient();
        siteClient = sdkClient.site();

        siteId = UUID.randomUUID();
        dataSourceId = "datasource-does-not-exist";
    }

    @AfterAll
    static void tearDown() {
        sdkClient.close();
    }

    /** Go {@code Test_NextSyncJobForEdgeDataSource}. */
    @Test
    void nextSyncJobForEdgeDataSource() {
        var syncInput = new SyncJobForEdgeDataSourceInput();
        syncInput.setEdgeSiteId(siteId.toString());
        syncInput.setDataSourceId(dataSourceId);

        assertThatThrownBy(() -> siteClient.nextSyncJobForEdgeDataSource(syncInput));
    }
}
