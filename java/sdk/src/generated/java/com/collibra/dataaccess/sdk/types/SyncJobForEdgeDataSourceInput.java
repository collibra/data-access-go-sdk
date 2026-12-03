package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class SyncJobForEdgeDataSourceInput {
  private String dataSourceId;

  private String edgeSiteId;

  public SyncJobForEdgeDataSourceInput() {
  }

  public SyncJobForEdgeDataSourceInput(String dataSourceId, String edgeSiteId) {
    this.dataSourceId = dataSourceId;
    this.edgeSiteId = edgeSiteId;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public String getEdgeSiteId() {
    return edgeSiteId;
  }

  public void setEdgeSiteId(String edgeSiteId) {
    this.edgeSiteId = edgeSiteId;
  }

  @Override
  public String toString() {
    return "SyncJobForEdgeDataSourceInput{dataSourceId='" + dataSourceId + "', edgeSiteId='" + edgeSiteId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SyncJobForEdgeDataSourceInput that = (SyncJobForEdgeDataSourceInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(edgeSiteId, that.edgeSiteId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, edgeSiteId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private String edgeSiteId;

    public SyncJobForEdgeDataSourceInput build() {
      SyncJobForEdgeDataSourceInput result = new SyncJobForEdgeDataSourceInput();
      result.dataSourceId = this.dataSourceId;
      result.edgeSiteId = this.edgeSiteId;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder edgeSiteId(String edgeSiteId) {
      this.edgeSiteId = edgeSiteId;
      return this;
    }
  }
}
