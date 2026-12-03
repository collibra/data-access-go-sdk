package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents the information about the access a specific user has on a data object across one or more access controls.
 */
@Generated
public class GroupedUserAccessReturnItem {
  /**
   * The permissions the user has on the data object.
   */
  private List<String> permissions;

  /**
   * The global permissions the user has on the data object.
   */
  private List<String> globalPermissions;

  /**
   * The data object the user has access to.
   */
  private DataObject dataObject;

  /**
   * The access controls that provide the access to the data object for the user.
   */
  private List<AccessControl> nearestAccessControls;

  /**
   * The time the access for the user expires. This will always be null when there are multiple items in nearestAccessControls
   */
  private Instant expiresAt;

  public GroupedUserAccessReturnItem() {
  }

  public GroupedUserAccessReturnItem(List<String> permissions, List<String> globalPermissions,
      DataObject dataObject, List<AccessControl> nearestAccessControls, Instant expiresAt) {
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.dataObject = dataObject;
    this.nearestAccessControls = nearestAccessControls;
    this.expiresAt = expiresAt;
  }

  /**
   * The permissions the user has on the data object.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * The global permissions the user has on the data object.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  /**
   * The data object the user has access to.
   */
  public DataObject getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObject dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * The access controls that provide the access to the data object for the user.
   */
  public List<AccessControl> getNearestAccessControls() {
    return nearestAccessControls;
  }

  public void setNearestAccessControls(List<AccessControl> nearestAccessControls) {
    this.nearestAccessControls = nearestAccessControls;
  }

  /**
   * The time the access for the user expires. This will always be null when there are multiple items in nearestAccessControls
   */
  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  @Override
  public String toString() {
    return "GroupedUserAccessReturnItem{permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', dataObject='" + dataObject + "', nearestAccessControls='" + nearestAccessControls + "', expiresAt='" + expiresAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GroupedUserAccessReturnItem that = (GroupedUserAccessReturnItem) o;
    return Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(nearestAccessControls, that.nearestAccessControls) &&
        Objects.equals(expiresAt, that.expiresAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permissions, globalPermissions, dataObject, nearestAccessControls, expiresAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The permissions the user has on the data object.
     */
    private List<String> permissions;

    /**
     * The global permissions the user has on the data object.
     */
    private List<String> globalPermissions;

    /**
     * The data object the user has access to.
     */
    private DataObject dataObject;

    /**
     * The access controls that provide the access to the data object for the user.
     */
    private List<AccessControl> nearestAccessControls;

    /**
     * The time the access for the user expires. This will always be null when there are multiple items in nearestAccessControls
     */
    private Instant expiresAt;

    public GroupedUserAccessReturnItem build() {
      GroupedUserAccessReturnItem result = new GroupedUserAccessReturnItem();
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.dataObject = this.dataObject;
      result.nearestAccessControls = this.nearestAccessControls;
      result.expiresAt = this.expiresAt;
      return result;
    }

    /**
     * The permissions the user has on the data object.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The global permissions the user has on the data object.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    /**
     * The data object the user has access to.
     */
    public Builder dataObject(DataObject dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * The access controls that provide the access to the data object for the user.
     */
    public Builder nearestAccessControls(List<AccessControl> nearestAccessControls) {
      this.nearestAccessControls = nearestAccessControls;
      return this;
    }

    /**
     * The time the access for the user expires. This will always be null when there are multiple items in nearestAccessControls
     */
    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }
  }
}
