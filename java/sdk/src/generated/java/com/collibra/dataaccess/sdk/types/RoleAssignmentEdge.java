package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [RoleAssignmentConnection]({{Types.RoleAssignmentConnection}})
 */
@Generated
public class RoleAssignmentEdge {
  /**
   * The actual role assignment.
   */
  private RoleAssignment node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public RoleAssignmentEdge() {
  }

  public RoleAssignmentEdge(RoleAssignment node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual role assignment.
   */
  public RoleAssignment getNode() {
    return node;
  }

  public void setNode(RoleAssignment node) {
    this.node = node;
  }

  /**
   * The cursor of this item for pagination.
   */
  public String getCursor() {
    return cursor;
  }

  public void setCursor(String cursor) {
    this.cursor = cursor;
  }

  @Override
  public String toString() {
    return "RoleAssignmentEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleAssignmentEdge that = (RoleAssignmentEdge) o;
    return Objects.equals(node, that.node) &&
        Objects.equals(cursor, that.cursor);
  }

  @Override
  public int hashCode() {
    return Objects.hash(node, cursor);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The actual role assignment.
     */
    private RoleAssignment node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public RoleAssignmentEdge build() {
      RoleAssignmentEdge result = new RoleAssignmentEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual role assignment.
     */
    public Builder node(RoleAssignment node) {
      this.node = node;
      return this;
    }

    /**
     * The cursor of this item for pagination.
     */
    public Builder cursor(String cursor) {
      this.cursor = cursor;
      return this;
    }
  }
}
