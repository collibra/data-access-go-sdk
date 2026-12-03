package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the change to a scope/source data object item in the access control.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlAbacScopeAuditLog implements AuditDiffItem {
  /**
   * The ID of the data object of the scope item.
   */
  private String dataObjectId;

  /**
   * The data object of the scope item.
   */
  private DataObjectResult dataObject;

  public AccessControlAbacScopeAuditLog() {
  }

  public AccessControlAbacScopeAuditLog(String dataObjectId, DataObjectResult dataObject) {
    this.dataObjectId = dataObjectId;
    this.dataObject = dataObject;
  }

  /**
   * The ID of the data object of the scope item.
   */
  public String getDataObjectId() {
    return dataObjectId;
  }

  public void setDataObjectId(String dataObjectId) {
    this.dataObjectId = dataObjectId;
  }

  /**
   * The data object of the scope item.
   */
  public DataObjectResult getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObjectResult dataObject) {
    this.dataObject = dataObject;
  }

  @Override
  public String toString() {
    return "AccessControlAbacScopeAuditLog{dataObjectId='" + dataObjectId + "', dataObject='" + dataObject + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlAbacScopeAuditLog that = (AccessControlAbacScopeAuditLog) o;
    return Objects.equals(dataObjectId, that.dataObjectId) &&
        Objects.equals(dataObject, that.dataObject);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObjectId, dataObject);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the data object of the scope item.
     */
    private String dataObjectId;

    /**
     * The data object of the scope item.
     */
    private DataObjectResult dataObject;

    public AccessControlAbacScopeAuditLog build() {
      AccessControlAbacScopeAuditLog result = new AccessControlAbacScopeAuditLog();
      result.dataObjectId = this.dataObjectId;
      result.dataObject = this.dataObject;
      return result;
    }

    /**
     * The ID of the data object of the scope item.
     */
    public Builder dataObjectId(String dataObjectId) {
      this.dataObjectId = dataObjectId;
      return this;
    }

    /**
     * The data object of the scope item.
     */
    public Builder dataObject(DataObjectResult dataObject) {
      this.dataObject = dataObject;
      return this;
    }
  }
}
