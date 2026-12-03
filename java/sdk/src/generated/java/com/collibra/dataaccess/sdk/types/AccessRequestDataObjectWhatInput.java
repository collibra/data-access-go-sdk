package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input type for a WHAT item for an access request, in case it is a data object.
 */
@Generated
public class AccessRequestDataObjectWhatInput {
  /**
   * The ID of the data object.
   */
  private String id;

  /**
   * The permissions that are requested on this data object.
   */
  private List<String> permissions;

  /**
   * The global permissions that are requested on this access control.
   */
  private List<String> globalPermissions;

  public AccessRequestDataObjectWhatInput() {
  }

  public AccessRequestDataObjectWhatInput(String id, List<String> permissions,
      List<String> globalPermissions) {
    this.id = id;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
  }

  /**
   * The ID of the data object.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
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
   * The global permissions that are requested on this access control.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  @Override
  public String toString() {
    return "AccessRequestDataObjectWhatInput{id='" + id + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestDataObjectWhatInput that = (AccessRequestDataObjectWhatInput) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, permissions, globalPermissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the data object.
     */
    private String id;

    /**
     * The permissions that are requested on this data object.
     */
    private List<String> permissions;

    /**
     * The global permissions that are requested on this access control.
     */
    private List<String> globalPermissions;

    public AccessRequestDataObjectWhatInput build() {
      AccessRequestDataObjectWhatInput result = new AccessRequestDataObjectWhatInput();
      result.id = this.id;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      return result;
    }

    /**
     * The ID of the data object.
     */
    public Builder id(String id) {
      this.id = id;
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
     * The global permissions that are requested on this access control.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }
  }
}
