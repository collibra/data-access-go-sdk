package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents the permissions granted by an access control on a specific data object.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessPermissions implements AccessPermissionsResult {
  /**
   * The permissions that are granted on the data object.
   */
  private List<String> permissions;

  /**
   * The global permissions that are granted on the data object.
   */
  private List<String> globalPermissions;

  public AccessPermissions() {
  }

  public AccessPermissions(List<String> permissions, List<String> globalPermissions) {
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
  }

  /**
   * The permissions that are granted on the data object.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * The global permissions that are granted on the data object.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  @Override
  public String toString() {
    return "AccessPermissions{permissions='" + permissions + "', globalPermissions='" + globalPermissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessPermissions that = (AccessPermissions) o;
    return Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permissions, globalPermissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The permissions that are granted on the data object.
     */
    private List<String> permissions;

    /**
     * The global permissions that are granted on the data object.
     */
    private List<String> globalPermissions;

    public AccessPermissions build() {
      AccessPermissions result = new AccessPermissions();
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      return result;
    }

    /**
     * The permissions that are granted on the data object.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The global permissions that are granted on the data object.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }
  }
}
