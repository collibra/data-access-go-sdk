package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [AccessControlConnection]({{Types.AccessControlConnection}})
 */
@Generated
public class AccessControlEdge {
  /**
   * The actual access control object.
   */
  private AccessControl node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public AccessControlEdge() {
  }

  public AccessControlEdge(AccessControl node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual access control object.
   */
  public AccessControl getNode() {
    return node;
  }

  public void setNode(AccessControl node) {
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
    return "AccessControlEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlEdge that = (AccessControlEdge) o;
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
     * The actual access control object.
     */
    private AccessControl node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public AccessControlEdge build() {
      AccessControlEdge result = new AccessControlEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual access control object.
     */
    public Builder node(AccessControl node) {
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
