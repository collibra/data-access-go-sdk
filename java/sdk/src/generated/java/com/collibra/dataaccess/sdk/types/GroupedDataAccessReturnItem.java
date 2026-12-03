package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents the information about the access a user has on a specific data object across one or more access controls.
 */
@Generated
public class GroupedDataAccessReturnItem {
  /**
   * The permissions the user has on the data object.
   */
  private List<String> permissions;

  /**
   * The global permissions the user has on the data object.
   */
  private List<String> globalPermissions;

  /**
   * The user that has the access on the data object.
   */
  private User user;

  /**
   * The access controls that provide the access to the data object for the user, limited to the first 100.
   */
  private List<AccessControl> nearestAccessControls;

  /**
   * The time the access for the user expires.
   */
  private Instant expiresAt;

  public GroupedDataAccessReturnItem() {
  }

  public GroupedDataAccessReturnItem(List<String> permissions, List<String> globalPermissions,
      User user, List<AccessControl> nearestAccessControls, Instant expiresAt) {
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.user = user;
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
   * The user that has the access on the data object.
   */
  public User getUser() {
    return user;
  }

  public void setUser(User user) {
    this.user = user;
  }

  /**
   * The access controls that provide the access to the data object for the user, limited to the first 100.
   */
  public List<AccessControl> getNearestAccessControls() {
    return nearestAccessControls;
  }

  public void setNearestAccessControls(List<AccessControl> nearestAccessControls) {
    this.nearestAccessControls = nearestAccessControls;
  }

  /**
   * The time the access for the user expires.
   */
  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  @Override
  public String toString() {
    return "GroupedDataAccessReturnItem{permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', user='" + user + "', nearestAccessControls='" + nearestAccessControls + "', expiresAt='" + expiresAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GroupedDataAccessReturnItem that = (GroupedDataAccessReturnItem) o;
    return Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(user, that.user) &&
        Objects.equals(nearestAccessControls, that.nearestAccessControls) &&
        Objects.equals(expiresAt, that.expiresAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permissions, globalPermissions, user, nearestAccessControls, expiresAt);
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
     * The user that has the access on the data object.
     */
    private User user;

    /**
     * The access controls that provide the access to the data object for the user, limited to the first 100.
     */
    private List<AccessControl> nearestAccessControls;

    /**
     * The time the access for the user expires.
     */
    private Instant expiresAt;

    public GroupedDataAccessReturnItem build() {
      GroupedDataAccessReturnItem result = new GroupedDataAccessReturnItem();
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.user = this.user;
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
     * The user that has the access on the data object.
     */
    public Builder user(User user) {
      this.user = user;
      return this;
    }

    /**
     * The access controls that provide the access to the data object for the user, limited to the first 100.
     */
    public Builder nearestAccessControls(List<AccessControl> nearestAccessControls) {
      this.nearestAccessControls = nearestAccessControls;
      return this;
    }

    /**
     * The time the access for the user expires.
     */
    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }
  }
}
