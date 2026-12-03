package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents the change to a WHAT data object item in the access control.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlWhatAuditLog implements AuditDiffItem {
  /**
   * The ID of the data object of the WHAT item.
   */
  private String dataObjectId;

  /**
   * The data object of the WHAT item.
   */
  private DataObjectResult dataObject;

  /**
   * The permissions that were removed in this change.
   */
  private List<String> removedPermissions;

  /**
   * The permissions that were added in this change.
   */
  private List<String> addedPermissions;

  /**
   * The global permissions that were removed in this change.
   */
  private List<String> removedGlobalPermissions;

  /**
   * The global permissions that were added in this change.
   */
  private List<String> addedGlobalPermissions;

  public AccessControlWhatAuditLog() {
  }

  public AccessControlWhatAuditLog(String dataObjectId, DataObjectResult dataObject,
      List<String> removedPermissions, List<String> addedPermissions,
      List<String> removedGlobalPermissions, List<String> addedGlobalPermissions) {
    this.dataObjectId = dataObjectId;
    this.dataObject = dataObject;
    this.removedPermissions = removedPermissions;
    this.addedPermissions = addedPermissions;
    this.removedGlobalPermissions = removedGlobalPermissions;
    this.addedGlobalPermissions = addedGlobalPermissions;
  }

  /**
   * The ID of the data object of the WHAT item.
   */
  public String getDataObjectId() {
    return dataObjectId;
  }

  public void setDataObjectId(String dataObjectId) {
    this.dataObjectId = dataObjectId;
  }

  /**
   * The data object of the WHAT item.
   */
  public DataObjectResult getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObjectResult dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * The permissions that were removed in this change.
   */
  public List<String> getRemovedPermissions() {
    return removedPermissions;
  }

  public void setRemovedPermissions(List<String> removedPermissions) {
    this.removedPermissions = removedPermissions;
  }

  /**
   * The permissions that were added in this change.
   */
  public List<String> getAddedPermissions() {
    return addedPermissions;
  }

  public void setAddedPermissions(List<String> addedPermissions) {
    this.addedPermissions = addedPermissions;
  }

  /**
   * The global permissions that were removed in this change.
   */
  public List<String> getRemovedGlobalPermissions() {
    return removedGlobalPermissions;
  }

  public void setRemovedGlobalPermissions(List<String> removedGlobalPermissions) {
    this.removedGlobalPermissions = removedGlobalPermissions;
  }

  /**
   * The global permissions that were added in this change.
   */
  public List<String> getAddedGlobalPermissions() {
    return addedGlobalPermissions;
  }

  public void setAddedGlobalPermissions(List<String> addedGlobalPermissions) {
    this.addedGlobalPermissions = addedGlobalPermissions;
  }

  @Override
  public String toString() {
    return "AccessControlWhatAuditLog{dataObjectId='" + dataObjectId + "', dataObject='" + dataObject + "', removedPermissions='" + removedPermissions + "', addedPermissions='" + addedPermissions + "', removedGlobalPermissions='" + removedGlobalPermissions + "', addedGlobalPermissions='" + addedGlobalPermissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhatAuditLog that = (AccessControlWhatAuditLog) o;
    return Objects.equals(dataObjectId, that.dataObjectId) &&
        Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(removedPermissions, that.removedPermissions) &&
        Objects.equals(addedPermissions, that.addedPermissions) &&
        Objects.equals(removedGlobalPermissions, that.removedGlobalPermissions) &&
        Objects.equals(addedGlobalPermissions, that.addedGlobalPermissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObjectId, dataObject, removedPermissions, addedPermissions, removedGlobalPermissions, addedGlobalPermissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the data object of the WHAT item.
     */
    private String dataObjectId;

    /**
     * The data object of the WHAT item.
     */
    private DataObjectResult dataObject;

    /**
     * The permissions that were removed in this change.
     */
    private List<String> removedPermissions;

    /**
     * The permissions that were added in this change.
     */
    private List<String> addedPermissions;

    /**
     * The global permissions that were removed in this change.
     */
    private List<String> removedGlobalPermissions;

    /**
     * The global permissions that were added in this change.
     */
    private List<String> addedGlobalPermissions;

    public AccessControlWhatAuditLog build() {
      AccessControlWhatAuditLog result = new AccessControlWhatAuditLog();
      result.dataObjectId = this.dataObjectId;
      result.dataObject = this.dataObject;
      result.removedPermissions = this.removedPermissions;
      result.addedPermissions = this.addedPermissions;
      result.removedGlobalPermissions = this.removedGlobalPermissions;
      result.addedGlobalPermissions = this.addedGlobalPermissions;
      return result;
    }

    /**
     * The ID of the data object of the WHAT item.
     */
    public Builder dataObjectId(String dataObjectId) {
      this.dataObjectId = dataObjectId;
      return this;
    }

    /**
     * The data object of the WHAT item.
     */
    public Builder dataObject(DataObjectResult dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * The permissions that were removed in this change.
     */
    public Builder removedPermissions(List<String> removedPermissions) {
      this.removedPermissions = removedPermissions;
      return this;
    }

    /**
     * The permissions that were added in this change.
     */
    public Builder addedPermissions(List<String> addedPermissions) {
      this.addedPermissions = addedPermissions;
      return this;
    }

    /**
     * The global permissions that were removed in this change.
     */
    public Builder removedGlobalPermissions(List<String> removedGlobalPermissions) {
      this.removedGlobalPermissions = removedGlobalPermissions;
      return this;
    }

    /**
     * The global permissions that were added in this change.
     */
    public Builder addedGlobalPermissions(List<String> addedGlobalPermissions) {
      this.addedGlobalPermissions = addedGlobalPermissions;
      return this;
    }
  }
}
