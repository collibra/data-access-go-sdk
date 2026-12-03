package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * The configuration details of a data source connected via an Edge Site.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataSourceLinkedEdgeSiteInfo implements DataSourceLinkedEdgeSiteInfoResult {
  private String edgeSiteId;

  private String edgeConnectionId;

  /**
   * Current health status of the linked Edge site. Null when no Edge site is linked or the status cannot be retrieved.
   */
  private EdgeSiteStatus siteStatus;

  private EdgeConnectorMetadata connectorMetaData;

  private List<SyncParameterValue> parameterValues;

  public DataSourceLinkedEdgeSiteInfo() {
  }

  public DataSourceLinkedEdgeSiteInfo(String edgeSiteId, String edgeConnectionId,
      EdgeSiteStatus siteStatus, EdgeConnectorMetadata connectorMetaData,
      List<SyncParameterValue> parameterValues) {
    this.edgeSiteId = edgeSiteId;
    this.edgeConnectionId = edgeConnectionId;
    this.siteStatus = siteStatus;
    this.connectorMetaData = connectorMetaData;
    this.parameterValues = parameterValues;
  }

  public String getEdgeSiteId() {
    return edgeSiteId;
  }

  public void setEdgeSiteId(String edgeSiteId) {
    this.edgeSiteId = edgeSiteId;
  }

  public String getEdgeConnectionId() {
    return edgeConnectionId;
  }

  public void setEdgeConnectionId(String edgeConnectionId) {
    this.edgeConnectionId = edgeConnectionId;
  }

  /**
   * Current health status of the linked Edge site. Null when no Edge site is linked or the status cannot be retrieved.
   */
  public EdgeSiteStatus getSiteStatus() {
    return siteStatus;
  }

  public void setSiteStatus(EdgeSiteStatus siteStatus) {
    this.siteStatus = siteStatus;
  }

  public EdgeConnectorMetadata getConnectorMetaData() {
    return connectorMetaData;
  }

  public void setConnectorMetaData(EdgeConnectorMetadata connectorMetaData) {
    this.connectorMetaData = connectorMetaData;
  }

  public List<SyncParameterValue> getParameterValues() {
    return parameterValues;
  }

  public void setParameterValues(List<SyncParameterValue> parameterValues) {
    this.parameterValues = parameterValues;
  }

  @Override
  public String toString() {
    return "DataSourceLinkedEdgeSiteInfo{edgeSiteId='" + edgeSiteId + "', edgeConnectionId='" + edgeConnectionId + "', siteStatus='" + siteStatus + "', connectorMetaData='" + connectorMetaData + "', parameterValues='" + parameterValues + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceLinkedEdgeSiteInfo that = (DataSourceLinkedEdgeSiteInfo) o;
    return Objects.equals(edgeSiteId, that.edgeSiteId) &&
        Objects.equals(edgeConnectionId, that.edgeConnectionId) &&
        Objects.equals(siteStatus, that.siteStatus) &&
        Objects.equals(connectorMetaData, that.connectorMetaData) &&
        Objects.equals(parameterValues, that.parameterValues);
  }

  @Override
  public int hashCode() {
    return Objects.hash(edgeSiteId, edgeConnectionId, siteStatus, connectorMetaData, parameterValues);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String edgeSiteId;

    private String edgeConnectionId;

    /**
     * Current health status of the linked Edge site. Null when no Edge site is linked or the status cannot be retrieved.
     */
    private EdgeSiteStatus siteStatus;

    private EdgeConnectorMetadata connectorMetaData;

    private List<SyncParameterValue> parameterValues;

    public DataSourceLinkedEdgeSiteInfo build() {
      DataSourceLinkedEdgeSiteInfo result = new DataSourceLinkedEdgeSiteInfo();
      result.edgeSiteId = this.edgeSiteId;
      result.edgeConnectionId = this.edgeConnectionId;
      result.siteStatus = this.siteStatus;
      result.connectorMetaData = this.connectorMetaData;
      result.parameterValues = this.parameterValues;
      return result;
    }

    public Builder edgeSiteId(String edgeSiteId) {
      this.edgeSiteId = edgeSiteId;
      return this;
    }

    public Builder edgeConnectionId(String edgeConnectionId) {
      this.edgeConnectionId = edgeConnectionId;
      return this;
    }

    /**
     * Current health status of the linked Edge site. Null when no Edge site is linked or the status cannot be retrieved.
     */
    public Builder siteStatus(EdgeSiteStatus siteStatus) {
      this.siteStatus = siteStatus;
      return this;
    }

    public Builder connectorMetaData(EdgeConnectorMetadata connectorMetaData) {
      this.connectorMetaData = connectorMetaData;
      return this;
    }

    public Builder parameterValues(List<SyncParameterValue> parameterValues) {
      this.parameterValues = parameterValues;
      return this;
    }
  }
}
