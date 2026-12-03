package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input for updating the assigned roles on an access control.
 */
@Generated
public class UpdateRoleAssigneesOnAccessControlInput {
  /**
   * The role and assignees to set.
   */
  private RoleAssigneeInput roleInput;

  /**
   * When updating the owners of a Row Filter/Grant, whether added/removed owners are also propagated to all Filter Rules/Grant Variations. Defaults to true.
   */
  private Boolean propagateToChildren = true;

  public UpdateRoleAssigneesOnAccessControlInput() {
  }

  public UpdateRoleAssigneesOnAccessControlInput(RoleAssigneeInput roleInput,
      Boolean propagateToChildren) {
    this.roleInput = roleInput;
    this.propagateToChildren = propagateToChildren;
  }

  /**
   * The role and assignees to set.
   */
  public RoleAssigneeInput getRoleInput() {
    return roleInput;
  }

  public void setRoleInput(RoleAssigneeInput roleInput) {
    this.roleInput = roleInput;
  }

  /**
   * When updating the owners of a Row Filter/Grant, whether added/removed owners are also propagated to all Filter Rules/Grant Variations. Defaults to true.
   */
  public Boolean getPropagateToChildren() {
    return propagateToChildren;
  }

  public void setPropagateToChildren(Boolean propagateToChildren) {
    this.propagateToChildren = propagateToChildren;
  }

  @Override
  public String toString() {
    return "UpdateRoleAssigneesOnAccessControlInput{roleInput='" + roleInput + "', propagateToChildren='" + propagateToChildren + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UpdateRoleAssigneesOnAccessControlInput that = (UpdateRoleAssigneesOnAccessControlInput) o;
    return Objects.equals(roleInput, that.roleInput) &&
        Objects.equals(propagateToChildren, that.propagateToChildren);
  }

  @Override
  public int hashCode() {
    return Objects.hash(roleInput, propagateToChildren);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The role and assignees to set.
     */
    private RoleAssigneeInput roleInput;

    /**
     * When updating the owners of a Row Filter/Grant, whether added/removed owners are also propagated to all Filter Rules/Grant Variations. Defaults to true.
     */
    private Boolean propagateToChildren = true;

    public UpdateRoleAssigneesOnAccessControlInput build() {
      UpdateRoleAssigneesOnAccessControlInput result = new UpdateRoleAssigneesOnAccessControlInput();
      result.roleInput = this.roleInput;
      result.propagateToChildren = this.propagateToChildren;
      return result;
    }

    /**
     * The role and assignees to set.
     */
    public Builder roleInput(RoleAssigneeInput roleInput) {
      this.roleInput = roleInput;
      return this;
    }

    /**
     * When updating the owners of a Row Filter/Grant, whether added/removed owners are also propagated to all Filter Rules/Grant Variations. Defaults to true.
     */
    public Builder propagateToChildren(Boolean propagateToChildren) {
      this.propagateToChildren = propagateToChildren;
      return this;
    }
  }
}
