package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [RoleOwnerAssignmentConnection]({{Types.RoleOwnerAssignmentConnection}})
 */
@Generated
public class RoleOwnerAssignmentEdge {
  /**
   * The actual owner assignment.
   */
  private RoleOwnerAssignment node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public RoleOwnerAssignmentEdge() {
  }

  public RoleOwnerAssignmentEdge(RoleOwnerAssignment node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual owner assignment.
   */
  public RoleOwnerAssignment getNode() {
    return node;
  }

  public void setNode(RoleOwnerAssignment node) {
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
    return "RoleOwnerAssignmentEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RoleOwnerAssignmentEdge that = (RoleOwnerAssignmentEdge) o;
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
     * The actual owner assignment.
     */
    private RoleOwnerAssignment node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public RoleOwnerAssignmentEdge build() {
      RoleOwnerAssignmentEdge result = new RoleOwnerAssignmentEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual owner assignment.
     */
    public Builder node(RoleOwnerAssignment node) {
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
