package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [GroupedUserAccessReturnItemConnection]({{Types.GroupedUserAccessReturnItemConnection}})
 */
@Generated
public class GroupedUserAccessReturnItemEdge {
  /**
   * The actual item in the edge.
   */
  private GroupedUserAccessReturnItem node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public GroupedUserAccessReturnItemEdge() {
  }

  public GroupedUserAccessReturnItemEdge(GroupedUserAccessReturnItem node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual item in the edge.
   */
  public GroupedUserAccessReturnItem getNode() {
    return node;
  }

  public void setNode(GroupedUserAccessReturnItem node) {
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
    return "GroupedUserAccessReturnItemEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GroupedUserAccessReturnItemEdge that = (GroupedUserAccessReturnItemEdge) o;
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
     * The actual item in the edge.
     */
    private GroupedUserAccessReturnItem node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public GroupedUserAccessReturnItemEdge build() {
      GroupedUserAccessReturnItemEdge result = new GroupedUserAccessReturnItemEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual item in the edge.
     */
    public Builder node(GroupedUserAccessReturnItem node) {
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
