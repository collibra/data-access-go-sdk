package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class EdgeSiteInfoResponse implements EdgeSiteInfoResult {
  private String edgeSiteId;

  private List<SyncConnectionInfo> connectors;

  public EdgeSiteInfoResponse() {
  }

  public EdgeSiteInfoResponse(String edgeSiteId, List<SyncConnectionInfo> connectors) {
    this.edgeSiteId = edgeSiteId;
    this.connectors = connectors;
  }

  public String getEdgeSiteId() {
    return edgeSiteId;
  }

  public void setEdgeSiteId(String edgeSiteId) {
    this.edgeSiteId = edgeSiteId;
  }

  public List<SyncConnectionInfo> getConnectors() {
    return connectors;
  }

  public void setConnectors(List<SyncConnectionInfo> connectors) {
    this.connectors = connectors;
  }

  @Override
  public String toString() {
    return "EdgeSiteInfoResponse{edgeSiteId='" + edgeSiteId + "', connectors='" + connectors + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeSiteInfoResponse that = (EdgeSiteInfoResponse) o;
    return Objects.equals(edgeSiteId, that.edgeSiteId) &&
        Objects.equals(connectors, that.connectors);
  }

  @Override
  public int hashCode() {
    return Objects.hash(edgeSiteId, connectors);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String edgeSiteId;

    private List<SyncConnectionInfo> connectors;

    public EdgeSiteInfoResponse build() {
      EdgeSiteInfoResponse result = new EdgeSiteInfoResponse();
      result.edgeSiteId = this.edgeSiteId;
      result.connectors = this.connectors;
      return result;
    }

    public Builder edgeSiteId(String edgeSiteId) {
      this.edgeSiteId = edgeSiteId;
      return this;
    }

    public Builder connectors(List<SyncConnectionInfo> connectors) {
      this.connectors = connectors;
      return this;
    }
  }
}
