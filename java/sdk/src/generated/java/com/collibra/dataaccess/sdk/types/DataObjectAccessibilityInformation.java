package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class DataObjectAccessibilityInformation {
  private List<String> permissions;

  private List<String> globalPermissions;

  private AccessControl accessControl;

  public DataObjectAccessibilityInformation() {
  }

  public DataObjectAccessibilityInformation(List<String> permissions,
      List<String> globalPermissions, AccessControl accessControl) {
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.accessControl = accessControl;
  }

  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  public AccessControl getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControl accessControl) {
    this.accessControl = accessControl;
  }

  @Override
  public String toString() {
    return "DataObjectAccessibilityInformation{permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', accessControl='" + accessControl + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectAccessibilityInformation that = (DataObjectAccessibilityInformation) o;
    return Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(accessControl, that.accessControl);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permissions, globalPermissions, accessControl);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> permissions;

    private List<String> globalPermissions;

    private AccessControl accessControl;

    public DataObjectAccessibilityInformation build() {
      DataObjectAccessibilityInformation result = new DataObjectAccessibilityInformation();
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.accessControl = this.accessControl;
      return result;
    }

    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    public Builder accessControl(AccessControl accessControl) {
      this.accessControl = accessControl;
      return this;
    }
  }
}
