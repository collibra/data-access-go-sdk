package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represent the change to a data source link from an access control.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlDataSourceAuditLog implements AuditDiffItem {
  /**
   * The ID of the data source that changed.
   */
  private String dataSourceId;

  /**
   * The actual data source object that changed.
   */
  private DataSourceResult dataSource;

  /**
   * The name of the data source that changed.
   */
  private String dataSourceName;

  /**
   * The change of the actual name of the access control in the data source.
   */
  private ModifiedString modifiedActualName;

  /**
   * The change of the type of the access control in the data source.
   */
  private ModifiedString modifiedType;

  public AccessControlDataSourceAuditLog() {
  }

  public AccessControlDataSourceAuditLog(String dataSourceId, DataSourceResult dataSource,
      String dataSourceName, ModifiedString modifiedActualName, ModifiedString modifiedType) {
    this.dataSourceId = dataSourceId;
    this.dataSource = dataSource;
    this.dataSourceName = dataSourceName;
    this.modifiedActualName = modifiedActualName;
    this.modifiedType = modifiedType;
  }

  /**
   * The ID of the data source that changed.
   */
  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  /**
   * The actual data source object that changed.
   */
  public DataSourceResult getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSourceResult dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * The name of the data source that changed.
   */
  public String getDataSourceName() {
    return dataSourceName;
  }

  public void setDataSourceName(String dataSourceName) {
    this.dataSourceName = dataSourceName;
  }

  /**
   * The change of the actual name of the access control in the data source.
   */
  public ModifiedString getModifiedActualName() {
    return modifiedActualName;
  }

  public void setModifiedActualName(ModifiedString modifiedActualName) {
    this.modifiedActualName = modifiedActualName;
  }

  /**
   * The change of the type of the access control in the data source.
   */
  public ModifiedString getModifiedType() {
    return modifiedType;
  }

  public void setModifiedType(ModifiedString modifiedType) {
    this.modifiedType = modifiedType;
  }

  @Override
  public String toString() {
    return "AccessControlDataSourceAuditLog{dataSourceId='" + dataSourceId + "', dataSource='" + dataSource + "', dataSourceName='" + dataSourceName + "', modifiedActualName='" + modifiedActualName + "', modifiedType='" + modifiedType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlDataSourceAuditLog that = (AccessControlDataSourceAuditLog) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(dataSourceName, that.dataSourceName) &&
        Objects.equals(modifiedActualName, that.modifiedActualName) &&
        Objects.equals(modifiedType, that.modifiedType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, dataSource, dataSourceName, modifiedActualName, modifiedType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the data source that changed.
     */
    private String dataSourceId;

    /**
     * The actual data source object that changed.
     */
    private DataSourceResult dataSource;

    /**
     * The name of the data source that changed.
     */
    private String dataSourceName;

    /**
     * The change of the actual name of the access control in the data source.
     */
    private ModifiedString modifiedActualName;

    /**
     * The change of the type of the access control in the data source.
     */
    private ModifiedString modifiedType;

    public AccessControlDataSourceAuditLog build() {
      AccessControlDataSourceAuditLog result = new AccessControlDataSourceAuditLog();
      result.dataSourceId = this.dataSourceId;
      result.dataSource = this.dataSource;
      result.dataSourceName = this.dataSourceName;
      result.modifiedActualName = this.modifiedActualName;
      result.modifiedType = this.modifiedType;
      return result;
    }

    /**
     * The ID of the data source that changed.
     */
    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    /**
     * The actual data source object that changed.
     */
    public Builder dataSource(DataSourceResult dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * The name of the data source that changed.
     */
    public Builder dataSourceName(String dataSourceName) {
      this.dataSourceName = dataSourceName;
      return this;
    }

    /**
     * The change of the actual name of the access control in the data source.
     */
    public Builder modifiedActualName(ModifiedString modifiedActualName) {
      this.modifiedActualName = modifiedActualName;
      return this;
    }

    /**
     * The change of the type of the access control in the data source.
     */
    public Builder modifiedType(ModifiedString modifiedType) {
      this.modifiedType = modifiedType;
      return this;
    }
  }
}
