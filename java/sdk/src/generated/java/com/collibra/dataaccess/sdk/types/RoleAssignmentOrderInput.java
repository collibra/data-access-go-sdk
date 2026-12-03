package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Sorting options for list role assignments.
 */
@Generated
public class RoleAssignmentOrderInput {
  private Sort resourceName;

  private Sort userName;

  private Sort roleName;

  public RoleAssignmentOrderInput() {
  }

  public RoleAssignmentOrderInput(Sort resourceName, Sort userName, Sort roleName) {
    this.resourceName = resourceName;
    this.userName = userName;
    this.roleName = roleName;
  }

  public Sort getResourceName() {
    return resourceName;
  }

  public void setResourceName(Sort resourceName) {
    this.resourceName = resourceName;
  }

  public Sort getUserName() {
    return userName;
  }

  public void setUserName(Sort userName) {
    this.userName = userName;
  }

  public Sort getRoleName() {
    return roleName;
  }

  public void setRoleName(Sort roleName) {
    this.roleName = roleName;
  }

  @Override
  public String toString() {
    return "RoleAssignmentOrderInput{resourceName='" + resourceName + "', userName='" + userName + "', roleName='" + roleName + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleAssignmentOrderInput that = (RoleAssignmentOrderInput) o;
    return Objects.equals(resourceName, that.resourceName) &&
        Objects.equals(userName, that.userName) &&
        Objects.equals(roleName, that.roleName);
  }

  @Override
  public int hashCode() {
    return Objects.hash(resourceName, userName, roleName);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort resourceName;

    private Sort userName;

    private Sort roleName;

    public RoleAssignmentOrderInput build() {
      RoleAssignmentOrderInput result = new RoleAssignmentOrderInput();
      result.resourceName = this.resourceName;
      result.userName = this.userName;
      result.roleName = this.roleName;
      return result;
    }

    public Builder resourceName(Sort resourceName) {
      this.resourceName = resourceName;
      return this;
    }

    public Builder userName(Sort userName) {
      this.userName = userName;
      return this;
    }

    public Builder roleName(Sort roleName) {
      this.roleName = roleName;
      return this;
    }
  }
}
