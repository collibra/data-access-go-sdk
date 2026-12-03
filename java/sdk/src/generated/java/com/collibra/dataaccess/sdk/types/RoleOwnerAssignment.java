package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Pairs an owner with the source(s) it was assigned from.
 */
@Generated
public class RoleOwnerAssignment {
  /**
   * The owner.
   */
  private RoleAssignmentTo owner;

  /**
   * How this owner was assigned. Contains both `Manual` and `Derived` if the same assignee holds a manually-assigned and a derived owner role on the resource.
   */
  private List<OwnerSource> sources;

  public RoleOwnerAssignment() {
  }

  public RoleOwnerAssignment(RoleAssignmentTo owner, List<OwnerSource> sources) {
    this.owner = owner;
    this.sources = sources;
  }

  /**
   * The owner.
   */
  public RoleAssignmentTo getOwner() {
    return owner;
  }

  public void setOwner(RoleAssignmentTo owner) {
    this.owner = owner;
  }

  /**
   * How this owner was assigned. Contains both `Manual` and `Derived` if the same assignee holds a manually-assigned and a derived owner role on the resource.
   */
  public List<OwnerSource> getSources() {
    return sources;
  }

  public void setSources(List<OwnerSource> sources) {
    this.sources = sources;
  }

  @Override
  public String toString() {
    return "RoleOwnerAssignment{owner='" + owner + "', sources='" + sources + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleOwnerAssignment that = (RoleOwnerAssignment) o;
    return Objects.equals(owner, that.owner) &&
        Objects.equals(sources, that.sources);
  }

  @Override
  public int hashCode() {
    return Objects.hash(owner, sources);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The owner.
     */
    private RoleAssignmentTo owner;

    /**
     * How this owner was assigned. Contains both `Manual` and `Derived` if the same assignee holds a manually-assigned and a derived owner role on the resource.
     */
    private List<OwnerSource> sources;

    public RoleOwnerAssignment build() {
      RoleOwnerAssignment result = new RoleOwnerAssignment();
      result.owner = this.owner;
      result.sources = this.sources;
      return result;
    }

    /**
     * The owner.
     */
    public Builder owner(RoleAssignmentTo owner) {
      this.owner = owner;
      return this;
    }

    /**
     * How this owner was assigned. Contains both `Manual` and `Derived` if the same assignee holds a manually-assigned and a derived owner role on the resource.
     */
    public Builder sources(List<OwnerSource> sources) {
      this.sources = sources;
      return this;
    }
  }
}
