package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [UsableAccessItemConnection]({{Types.UsableAccessItemConnection}})
 */
@Generated
public class UsableAccessItemEdge {
  /**
   * The actual item in the edge.
   */
  private UsableAccessItem node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public UsableAccessItemEdge() {
  }

  public UsableAccessItemEdge(UsableAccessItem node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual item in the edge.
   */
  public UsableAccessItem getNode() {
    return node;
  }

  public void setNode(UsableAccessItem node) {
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
    return "UsableAccessItemEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UsableAccessItemEdge that = (UsableAccessItemEdge) o;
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
    private UsableAccessItem node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public UsableAccessItemEdge build() {
      UsableAccessItemEdge result = new UsableAccessItemEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual item in the edge.
     */
    public Builder node(UsableAccessItem node) {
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
