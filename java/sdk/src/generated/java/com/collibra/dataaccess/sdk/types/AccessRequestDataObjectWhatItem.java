package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents a WHAT item of the access request in case it is a data object.
 */
@Generated
public class AccessRequestDataObjectWhatItem {
  /**
   * The data object that is requested access to.
   */
  private DataObject dataObject;

  /**
   * The permissions that are requested on this data object.
   */
  private List<String> permissions;

  /**
   * The global permissions that are requested on this data object.
   */
  private List<String> globalPermissions;

  public AccessRequestDataObjectWhatItem() {
  }

  public AccessRequestDataObjectWhatItem(DataObject dataObject, List<String> permissions,
      List<String> globalPermissions) {
    this.dataObject = dataObject;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
  }

  /**
   * The data object that is requested access to.
   */
  public DataObject getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObject dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * The permissions that are requested on this data object.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * The global permissions that are requested on this data object.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  @Override
  public String toString() {
    return "AccessRequestDataObjectWhatItem{dataObject='" + dataObject + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestDataObjectWhatItem that = (AccessRequestDataObjectWhatItem) o;
    return Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject, permissions, globalPermissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The data object that is requested access to.
     */
    private DataObject dataObject;

    /**
     * The permissions that are requested on this data object.
     */
    private List<String> permissions;

    /**
     * The global permissions that are requested on this data object.
     */
    private List<String> globalPermissions;

    public AccessRequestDataObjectWhatItem build() {
      AccessRequestDataObjectWhatItem result = new AccessRequestDataObjectWhatItem();
      result.dataObject = this.dataObject;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      return result;
    }

    /**
     * The data object that is requested access to.
     */
    public Builder dataObject(DataObject dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * The permissions that are requested on this data object.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The global permissions that are requested on this data object.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }
  }
}
