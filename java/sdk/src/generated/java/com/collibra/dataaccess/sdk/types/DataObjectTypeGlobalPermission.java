package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Describes the global permissions on a data object type.
 */
@Generated
public class DataObjectTypeGlobalPermission {
  /**
   * The global permission.
   */
  private String globalPermission;

  /**
   * The data source specific permissions the global permission corresponds with.
   */
  private List<String> permissions;

  public DataObjectTypeGlobalPermission() {
  }

  public DataObjectTypeGlobalPermission(String globalPermission, List<String> permissions) {
    this.globalPermission = globalPermission;
    this.permissions = permissions;
  }

  /**
   * The global permission.
   */
  public String getGlobalPermission() {
    return globalPermission;
  }

  public void setGlobalPermission(String globalPermission) {
    this.globalPermission = globalPermission;
  }

  /**
   * The data source specific permissions the global permission corresponds with.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  @Override
  public String toString() {
    return "DataObjectTypeGlobalPermission{globalPermission='" + globalPermission + "', permissions='" + permissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectTypeGlobalPermission that = (DataObjectTypeGlobalPermission) o;
    return Objects.equals(globalPermission, that.globalPermission) &&
        Objects.equals(permissions, that.permissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(globalPermission, permissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The global permission.
     */
    private String globalPermission;

    /**
     * The data source specific permissions the global permission corresponds with.
     */
    private List<String> permissions;

    public DataObjectTypeGlobalPermission build() {
      DataObjectTypeGlobalPermission result = new DataObjectTypeGlobalPermission();
      result.globalPermission = this.globalPermission;
      result.permissions = this.permissions;
      return result;
    }

    /**
     * The global permission.
     */
    public Builder globalPermission(String globalPermission) {
      this.globalPermission = globalPermission;
      return this;
    }

    /**
     * The data source specific permissions the global permission corresponds with.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }
  }
}
