package com.collibra.dataaccess.sdk.services;

import java.util.HashMap;
import java.util.Map;

import com.collibra.dataaccess.sdk.exception.InvalidInputException;
import com.collibra.dataaccess.sdk.exception.NotFoundException;
import com.collibra.dataaccess.sdk.exception.PermissionDeniedException;
import com.collibra.dataaccess.sdk.exception.UnexpectedResponseException;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.types.EdgeSiteInfoInput;
import com.collibra.dataaccess.sdk.types.EdgeSiteInfoResponse;
import com.collibra.dataaccess.sdk.types.EdgeSiteInfoResult;
import com.collibra.dataaccess.sdk.types.EdgeSiteUpdateResponse;
import com.collibra.dataaccess.sdk.types.EdgeSiteUpdateResult;
import com.collibra.dataaccess.sdk.types.InvalidInputError;
import com.collibra.dataaccess.sdk.types.NotFoundError;
import com.collibra.dataaccess.sdk.types.PermissionDeniedError;
import com.collibra.dataaccess.sdk.types.SyncJob;
import com.collibra.dataaccess.sdk.types.SyncJobForEdgeDataSourceInput;
import com.collibra.dataaccess.sdk.types.SyncJobResult;

/** Operations on edge sites. */
public class SiteService {
    private final GraphQlClient client;

    public SiteService(GraphQlClient client) {
        this.client = client;
    }

    /** Updates the parameter definitions of an edge site. */
    public void updateSiteSettings(EdgeSiteInfoInput siteInfo) {
        var response = client.execute("UpdateSiteSettings", Map.of("input", siteInfo));
        switch (response.get("updateEdgeSiteParameterDefinitions", EdgeSiteUpdateResult.class)) {
            case EdgeSiteUpdateResponse ignored -> {}
            case PermissionDeniedError e -> throw new PermissionDeniedException("updateSiteSettings", e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
            case null -> throw new UnexpectedResponseException(null);
        }
    }

    /**
     * Returns the next sync job for an edge data source.
     *
     * @return the job, or {@code null} when there is none
     */
    public SyncJob nextSyncJobForEdgeDataSource(SyncJobForEdgeDataSourceInput syncInput) {
        var response = client.execute("NextSyncJobForEdgeDataSource", Map.of("syncInput", syncInput));
        return switch (response.get("nextSyncJobForEdgeDataSource", SyncJobResult.class)) {
            case null -> null;
            case SyncJob job -> job;
            case PermissionDeniedError e -> throw new PermissionDeniedException("nextSyncJobForSite", e.getMessage());
            case InvalidInputError e -> throw new InvalidInputException(e.getMessage());
            case NotFoundError e -> throw new NotFoundException(syncInput.getDataSourceId(), null, e.getMessage());
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }

    /** Returns information about an edge site. */
    public EdgeSiteInfoResponse siteInfo(String siteId) {
        var variables = new HashMap<String, Object>();
        variables.put("site", siteId);
        var response = client.execute("EdgeSiteInfo", variables);
        return switch (response.get("edgeSiteInfo", EdgeSiteInfoResult.class)) {
            case EdgeSiteInfoResponse info -> info;
            case PermissionDeniedError e -> throw new PermissionDeniedException("edgeSiteInfo", e.getMessage());
            case NotFoundError e -> throw new NotFoundException(siteId, null, e.getMessage());
            case null -> throw new UnexpectedResponseException(null);
            case Object other -> throw new UnexpectedResponseException(other);
        };
    }
}
