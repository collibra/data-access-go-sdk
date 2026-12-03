package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [AccessWhoItemConnection]({{Types.AccessWhoItemConnection}})
 */
@Generated
public class AccessWhoItemEdge {
  /**
   * The actual WHO item in the WHO list.
   */
  private AccessWhoItem node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public AccessWhoItemEdge() {
  }

  public AccessWhoItemEdge(AccessWhoItem node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual WHO item in the WHO list.
   */
  public AccessWhoItem getNode() {
    return node;
  }

  public void setNode(AccessWhoItem node) {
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
    return "AccessWhoItemEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessWhoItemEdge that = (AccessWhoItemEdge) o;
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
     * The actual WHO item in the WHO list.
     */
    private AccessWhoItem node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public AccessWhoItemEdge build() {
      AccessWhoItemEdge result = new AccessWhoItemEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual WHO item in the WHO list.
     */
    public Builder node(AccessWhoItem node) {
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
