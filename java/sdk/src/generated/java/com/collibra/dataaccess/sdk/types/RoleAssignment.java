package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents the assignment of a role.
 */
@Generated
public class RoleAssignment {
  /**
   * The unique identifier for this role assignment.
   */
  private String id;

  /**
   * Describes who/what the role is assigned to.
   */
  private RoleAssignmentTo to;

  /**
   * Optionally describes which entity the role is assigned on.
   */
  private RoleAssignmentOn on;

  /**
   * The role that is assigned.
   */
  private Role role;

  /**
   * The time at which this role assignment was first created.
   */
  private Instant createdAt;

  /**
   * The time at which this role assignment was last modified.
   */
  private Instant modifiedAt;

  public RoleAssignment() {
  }

  public RoleAssignment(String id, RoleAssignmentTo to, RoleAssignmentOn on, Role role,
      Instant createdAt, Instant modifiedAt) {
    this.id = id;
    this.to = to;
    this.on = on;
    this.role = role;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
  }

  /**
   * The unique identifier for this role assignment.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Describes who/what the role is assigned to.
   */
  public RoleAssignmentTo getTo() {
    return to;
  }

  public void setTo(RoleAssignmentTo to) {
    this.to = to;
  }

  /**
   * Optionally describes which entity the role is assigned on.
   */
  public RoleAssignmentOn getOn() {
    return on;
  }

  public void setOn(RoleAssignmentOn on) {
    this.on = on;
  }

  /**
   * The role that is assigned.
   */
  public Role getRole() {
    return role;
  }

  public void setRole(Role role) {
    this.role = role;
  }

  /**
   * The time at which this role assignment was first created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * The time at which this role assignment was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  @Override
  public String toString() {
    return "RoleAssignment{id='" + id + "', to='" + to + "', on='" + on + "', role='" + role + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleAssignment that = (RoleAssignment) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(to, that.to) &&
        Objects.equals(on, that.on) &&
        Objects.equals(role, that.role) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, to, on, role, createdAt, modifiedAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The unique identifier for this role assignment.
     */
    private String id;

    /**
     * Describes who/what the role is assigned to.
     */
    private RoleAssignmentTo to;

    /**
     * Optionally describes which entity the role is assigned on.
     */
    private RoleAssignmentOn on;

    /**
     * The role that is assigned.
     */
    private Role role;

    /**
     * The time at which this role assignment was first created.
     */
    private Instant createdAt;

    /**
     * The time at which this role assignment was last modified.
     */
    private Instant modifiedAt;

    public RoleAssignment build() {
      RoleAssignment result = new RoleAssignment();
      result.id = this.id;
      result.to = this.to;
      result.on = this.on;
      result.role = this.role;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      return result;
    }

    /**
     * The unique identifier for this role assignment.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Describes who/what the role is assigned to.
     */
    public Builder to(RoleAssignmentTo to) {
      this.to = to;
      return this;
    }

    /**
     * Optionally describes which entity the role is assigned on.
     */
    public Builder on(RoleAssignmentOn on) {
      this.on = on;
      return this;
    }

    /**
     * The role that is assigned.
     */
    public Builder role(Role role) {
      this.role = role;
      return this;
    }

    /**
     * The time at which this role assignment was first created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * The time at which this role assignment was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }
  }
}
