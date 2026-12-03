package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Describes the filter options for listing role assignments.
 */
@Generated
public class RoleAssignmentFilterInput {
  /**
   * Filter on assignments on a specific resource.
   */
  private String resource;

  /**
   * Filter assignments for a specific role.
   */
  private String role;

  /**
   * Filter assignments to a specific user.
   */
  private String user;

  /**
   * Also included inherited assignments (from ancestor resources). By default (if not set), this is true.
   */
  private Boolean inherited;

  /**
   * If true, only the assignments on the ancestor resources are returned. By default (if not set), this is false.
   */
  private Boolean inheritedOnly;

  private Boolean excludeDelegations;

  private Boolean excludeDelegated;

  public RoleAssignmentFilterInput() {
  }

  public RoleAssignmentFilterInput(String resource, String role, String user, Boolean inherited,
      Boolean inheritedOnly, Boolean excludeDelegations, Boolean excludeDelegated) {
    this.resource = resource;
    this.role = role;
    this.user = user;
    this.inherited = inherited;
    this.inheritedOnly = inheritedOnly;
    this.excludeDelegations = excludeDelegations;
    this.excludeDelegated = excludeDelegated;
  }

  /**
   * Filter on assignments on a specific resource.
   */
  public String getResource() {
    return resource;
  }

  public void setResource(String resource) {
    this.resource = resource;
  }

  /**
   * Filter assignments for a specific role.
   */
  public String getRole() {
    return role;
  }

  public void setRole(String role) {
    this.role = role;
  }

  /**
   * Filter assignments to a specific user.
   */
  public String getUser() {
    return user;
  }

  public void setUser(String user) {
    this.user = user;
  }

  /**
   * Also included inherited assignments (from ancestor resources). By default (if not set), this is true.
   */
  public Boolean getInherited() {
    return inherited;
  }

  public void setInherited(Boolean inherited) {
    this.inherited = inherited;
  }

  /**
   * If true, only the assignments on the ancestor resources are returned. By default (if not set), this is false.
   */
  public Boolean getInheritedOnly() {
    return inheritedOnly;
  }

  public void setInheritedOnly(Boolean inheritedOnly) {
    this.inheritedOnly = inheritedOnly;
  }

  public Boolean getExcludeDelegations() {
    return excludeDelegations;
  }

  public void setExcludeDelegations(Boolean excludeDelegations) {
    this.excludeDelegations = excludeDelegations;
  }

  public Boolean getExcludeDelegated() {
    return excludeDelegated;
  }

  public void setExcludeDelegated(Boolean excludeDelegated) {
    this.excludeDelegated = excludeDelegated;
  }

  @Override
  public String toString() {
    return "RoleAssignmentFilterInput{resource='" + resource + "', role='" + role + "', user='" + user + "', inherited='" + inherited + "', inheritedOnly='" + inheritedOnly + "', excludeDelegations='" + excludeDelegations + "', excludeDelegated='" + excludeDelegated + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleAssignmentFilterInput that = (RoleAssignmentFilterInput) o;
    return Objects.equals(resource, that.resource) &&
        Objects.equals(role, that.role) &&
        Objects.equals(user, that.user) &&
        Objects.equals(inherited, that.inherited) &&
        Objects.equals(inheritedOnly, that.inheritedOnly) &&
        Objects.equals(excludeDelegations, that.excludeDelegations) &&
        Objects.equals(excludeDelegated, that.excludeDelegated);
  }

  @Override
  public int hashCode() {
    return Objects.hash(resource, role, user, inherited, inheritedOnly, excludeDelegations, excludeDelegated);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Filter on assignments on a specific resource.
     */
    private String resource;

    /**
     * Filter assignments for a specific role.
     */
    private String role;

    /**
     * Filter assignments to a specific user.
     */
    private String user;

    /**
     * Also included inherited assignments (from ancestor resources). By default (if not set), this is true.
     */
    private Boolean inherited;

    /**
     * If true, only the assignments on the ancestor resources are returned. By default (if not set), this is false.
     */
    private Boolean inheritedOnly;

    private Boolean excludeDelegations;

    private Boolean excludeDelegated;

    public RoleAssignmentFilterInput build() {
      RoleAssignmentFilterInput result = new RoleAssignmentFilterInput();
      result.resource = this.resource;
      result.role = this.role;
      result.user = this.user;
      result.inherited = this.inherited;
      result.inheritedOnly = this.inheritedOnly;
      result.excludeDelegations = this.excludeDelegations;
      result.excludeDelegated = this.excludeDelegated;
      return result;
    }

    /**
     * Filter on assignments on a specific resource.
     */
    public Builder resource(String resource) {
      this.resource = resource;
      return this;
    }

    /**
     * Filter assignments for a specific role.
     */
    public Builder role(String role) {
      this.role = role;
      return this;
    }

    /**
     * Filter assignments to a specific user.
     */
    public Builder user(String user) {
      this.user = user;
      return this;
    }

    /**
     * Also included inherited assignments (from ancestor resources). By default (if not set), this is true.
     */
    public Builder inherited(Boolean inherited) {
      this.inherited = inherited;
      return this;
    }

    /**
     * If true, only the assignments on the ancestor resources are returned. By default (if not set), this is false.
     */
    public Builder inheritedOnly(Boolean inheritedOnly) {
      this.inheritedOnly = inheritedOnly;
      return this;
    }

    public Builder excludeDelegations(Boolean excludeDelegations) {
      this.excludeDelegations = excludeDelegations;
      return this;
    }

    public Builder excludeDelegated(Boolean excludeDelegated) {
      this.excludeDelegated = excludeDelegated;
      return this;
    }
  }
}
