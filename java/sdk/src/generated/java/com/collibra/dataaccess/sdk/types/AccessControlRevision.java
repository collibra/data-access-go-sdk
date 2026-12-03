package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a specific version of an access control at a certain point in time.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlRevision implements AccessControlWhoLastRevisionItem, AuditRoleAssignmentOnLastRevision, AuditRoleAssignmentToLastRevision {
  /**
   * The ID of the access control.
   */
  private String id;

  /**
   * The name of the access control at that point in time.
   */
  private String name;

  /**
   * The action of the access control at that point in time.
   */
  private AccessControlAction action;

  /**
   * The state of the access control at that point in time.
   */
  private AccessControlState state;

  /**
   * The description of the access control at that point in time.
   */
  private String description;

  public AccessControlRevision() {
  }

  public AccessControlRevision(String id, String name, AccessControlAction action,
      AccessControlState state, String description) {
    this.id = id;
    this.name = name;
    this.action = action;
    this.state = state;
    this.description = description;
  }

  /**
   * The ID of the access control.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The name of the access control at that point in time.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The action of the access control at that point in time.
   */
  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  /**
   * The state of the access control at that point in time.
   */
  public AccessControlState getState() {
    return state;
  }

  public void setState(AccessControlState state) {
    this.state = state;
  }

  /**
   * The description of the access control at that point in time.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  @Override
  public String toString() {
    return "AccessControlRevision{id='" + id + "', name='" + name + "', action='" + action + "', state='" + state + "', description='" + description + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlRevision that = (AccessControlRevision) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(action, that.action) &&
        Objects.equals(state, that.state) &&
        Objects.equals(description, that.description);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, action, state, description);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the access control.
     */
    private String id;

    /**
     * The name of the access control at that point in time.
     */
    private String name;

    /**
     * The action of the access control at that point in time.
     */
    private AccessControlAction action;

    /**
     * The state of the access control at that point in time.
     */
    private AccessControlState state;

    /**
     * The description of the access control at that point in time.
     */
    private String description;

    public AccessControlRevision build() {
      AccessControlRevision result = new AccessControlRevision();
      result.id = this.id;
      result.name = this.name;
      result.action = this.action;
      result.state = this.state;
      result.description = this.description;
      return result;
    }

    /**
     * The ID of the access control.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The name of the access control at that point in time.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The action of the access control at that point in time.
     */
    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    /**
     * The state of the access control at that point in time.
     */
    public Builder state(AccessControlState state) {
      this.state = state;
      return this;
    }

    /**
     * The description of the access control at that point in time.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }
  }
}
