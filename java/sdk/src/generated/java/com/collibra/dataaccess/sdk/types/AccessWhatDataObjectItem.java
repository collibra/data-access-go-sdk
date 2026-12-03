package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents the data object item in the WHAT list of an access control.
 */
@Generated
public class AccessWhatDataObjectItem {
  /**
   * The permissions that are granted on this data object in the access control.
   */
  private List<String> permissions;

  /**
   * The global permissions that are granted on this data object in the access control.
   */
  private List<String> globalPermissions;

  /**
   * The data object that the access is provided on (granted, masked or filtered).
   */
  private DataObject dataObject;

  /**
   * The optional expiration time for this WHAT item. This is only used for Direct Access grants.
   */
  private Instant expiresAt;

  public AccessWhatDataObjectItem() {
  }

  public AccessWhatDataObjectItem(List<String> permissions, List<String> globalPermissions,
      DataObject dataObject, Instant expiresAt) {
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.dataObject = dataObject;
    this.expiresAt = expiresAt;
  }

  /**
   * The permissions that are granted on this data object in the access control.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * The global permissions that are granted on this data object in the access control.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  /**
   * The data object that the access is provided on (granted, masked or filtered).
   */
  public DataObject getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObject dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * The optional expiration time for this WHAT item. This is only used for Direct Access grants.
   */
  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  @Override
  public String toString() {
    return "AccessWhatDataObjectItem{permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', dataObject='" + dataObject + "', expiresAt='" + expiresAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessWhatDataObjectItem that = (AccessWhatDataObjectItem) o;
    return Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(expiresAt, that.expiresAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permissions, globalPermissions, dataObject, expiresAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The permissions that are granted on this data object in the access control.
     */
    private List<String> permissions;

    /**
     * The global permissions that are granted on this data object in the access control.
     */
    private List<String> globalPermissions;

    /**
     * The data object that the access is provided on (granted, masked or filtered).
     */
    private DataObject dataObject;

    /**
     * The optional expiration time for this WHAT item. This is only used for Direct Access grants.
     */
    private Instant expiresAt;

    public AccessWhatDataObjectItem build() {
      AccessWhatDataObjectItem result = new AccessWhatDataObjectItem();
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.dataObject = this.dataObject;
      result.expiresAt = this.expiresAt;
      return result;
    }

    /**
     * The permissions that are granted on this data object in the access control.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The global permissions that are granted on this data object in the access control.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    /**
     * The data object that the access is provided on (granted, masked or filtered).
     */
    public Builder dataObject(DataObject dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * The optional expiration time for this WHAT item. This is only used for Direct Access grants.
     */
    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }
  }
}
