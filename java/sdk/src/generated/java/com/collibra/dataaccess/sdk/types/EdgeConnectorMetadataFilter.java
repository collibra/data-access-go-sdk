package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class EdgeConnectorMetadataFilter {
  private String edgeSiteId;

  private String dataSourceType;

  public EdgeConnectorMetadataFilter() {
  }

  public EdgeConnectorMetadataFilter(String edgeSiteId, String dataSourceType) {
    this.edgeSiteId = edgeSiteId;
    this.dataSourceType = dataSourceType;
  }

  public String getEdgeSiteId() {
    return edgeSiteId;
  }

  public void setEdgeSiteId(String edgeSiteId) {
    this.edgeSiteId = edgeSiteId;
  }

  public String getDataSourceType() {
    return dataSourceType;
  }

  public void setDataSourceType(String dataSourceType) {
    this.dataSourceType = dataSourceType;
  }

  @Override
  public String toString() {
    return "EdgeConnectorMetadataFilter{edgeSiteId='" + edgeSiteId + "', dataSourceType='" + dataSourceType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeConnectorMetadataFilter that = (EdgeConnectorMetadataFilter) o;
    return Objects.equals(edgeSiteId, that.edgeSiteId) &&
        Objects.equals(dataSourceType, that.dataSourceType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(edgeSiteId, dataSourceType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String edgeSiteId;

    private String dataSourceType;

    public EdgeConnectorMetadataFilter build() {
      EdgeConnectorMetadataFilter result = new EdgeConnectorMetadataFilter();
      result.edgeSiteId = this.edgeSiteId;
      result.dataSourceType = this.dataSourceType;
      return result;
    }

    public Builder edgeSiteId(String edgeSiteId) {
      this.edgeSiteId = edgeSiteId;
      return this;
    }

    public Builder dataSourceType(String dataSourceType) {
      this.dataSourceType = dataSourceType;
      return this;
    }
  }
}
