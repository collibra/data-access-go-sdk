package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object for defining the role and assignee of the assignment to a resource.
 */
@Generated
public class RoleAssigneeInput {
  /**
   * The role to assign.
   */
  private String roleID;

  /**
   * The assignees to assign the role to.
   */
  private List<String> assignees;

  public RoleAssigneeInput() {
  }

  public RoleAssigneeInput(String roleID, List<String> assignees) {
    this.roleID = roleID;
    this.assignees = assignees;
  }

  /**
   * The role to assign.
   */
  public String getRoleID() {
    return roleID;
  }

  public void setRoleID(String roleID) {
    this.roleID = roleID;
  }

  /**
   * The assignees to assign the role to.
   */
  public List<String> getAssignees() {
    return assignees;
  }

  public void setAssignees(List<String> assignees) {
    this.assignees = assignees;
  }

  @Override
  public String toString() {
    return "RoleAssigneeInput{roleID='" + roleID + "', assignees='" + assignees + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleAssigneeInput that = (RoleAssigneeInput) o;
    return Objects.equals(roleID, that.roleID) &&
        Objects.equals(assignees, that.assignees);
  }

  @Override
  public int hashCode() {
    return Objects.hash(roleID, assignees);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The role to assign.
     */
    private String roleID;

    /**
     * The assignees to assign the role to.
     */
    private List<String> assignees;

    public RoleAssigneeInput build() {
      RoleAssigneeInput result = new RoleAssigneeInput();
      result.roleID = this.roleID;
      result.assignees = this.assignees;
      return result;
    }

    /**
     * The role to assign.
     */
    public Builder roleID(String roleID) {
      this.roleID = roleID;
      return this;
    }

    /**
     * The assignees to assign the role to.
     */
    public Builder assignees(List<String> assignees) {
      this.assignees = assignees;
      return this;
    }
  }
}
