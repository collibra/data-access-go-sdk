package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class PermissionFilter {
  private List<PermissionSelection> permissions;

  public PermissionFilter() {
  }

  public PermissionFilter(List<PermissionSelection> permissions) {
    this.permissions = permissions;
  }

  public List<PermissionSelection> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<PermissionSelection> permissions) {
    this.permissions = permissions;
  }

  @Override
  public String toString() {
    return "PermissionFilter{permissions='" + permissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PermissionFilter that = (PermissionFilter) o;
    return Objects.equals(permissions, that.permissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(permissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<PermissionSelection> permissions;

    public PermissionFilter build() {
      PermissionFilter result = new PermissionFilter();
      result.permissions = this.permissions;
      return result;
    }

    public Builder permissions(List<PermissionSelection> permissions) {
      this.permissions = permissions;
      return this;
    }
  }
}
