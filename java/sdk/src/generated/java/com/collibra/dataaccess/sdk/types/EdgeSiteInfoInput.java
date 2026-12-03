package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class EdgeSiteInfoInput {
  private String edgeSiteId;

  private boolean external = true;

  private List<EdgeSiteConnectorInfoInput> connectors;

  public EdgeSiteInfoInput() {
  }

  public EdgeSiteInfoInput(String edgeSiteId, boolean external,
      List<EdgeSiteConnectorInfoInput> connectors) {
    this.edgeSiteId = edgeSiteId;
    this.external = external;
    this.connectors = connectors;
  }

  public String getEdgeSiteId() {
    return edgeSiteId;
  }

  public void setEdgeSiteId(String edgeSiteId) {
    this.edgeSiteId = edgeSiteId;
  }

  public boolean getExternal() {
    return external;
  }

  public void setExternal(boolean external) {
    this.external = external;
  }

  public List<EdgeSiteConnectorInfoInput> getConnectors() {
    return connectors;
  }

  public void setConnectors(List<EdgeSiteConnectorInfoInput> connectors) {
    this.connectors = connectors;
  }

  @Override
  public String toString() {
    return "EdgeSiteInfoInput{edgeSiteId='" + edgeSiteId + "', external='" + external + "', connectors='" + connectors + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeSiteInfoInput that = (EdgeSiteInfoInput) o;
    return Objects.equals(edgeSiteId, that.edgeSiteId) &&
        external == that.external &&
        Objects.equals(connectors, that.connectors);
  }

  @Override
  public int hashCode() {
    return Objects.hash(edgeSiteId, external, connectors);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String edgeSiteId;

    private boolean external = true;

    private List<EdgeSiteConnectorInfoInput> connectors;

    public EdgeSiteInfoInput build() {
      EdgeSiteInfoInput result = new EdgeSiteInfoInput();
      result.edgeSiteId = this.edgeSiteId;
      result.external = this.external;
      result.connectors = this.connectors;
      return result;
    }

    public Builder edgeSiteId(String edgeSiteId) {
      this.edgeSiteId = edgeSiteId;
      return this;
    }

    public Builder external(boolean external) {
      this.external = external;
      return this;
    }

    public Builder connectors(List<EdgeSiteConnectorInfoInput> connectors) {
      this.connectors = connectors;
      return this;
    }
  }
}
