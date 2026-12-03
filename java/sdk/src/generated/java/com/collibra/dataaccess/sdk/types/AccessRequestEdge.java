package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [AccessRequestConnection]({{Types.AccessRequestConnection}})
 */
@Generated
public class AccessRequestEdge {
  /**
   * The actual access request object.
   */
  private AccessRequest node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public AccessRequestEdge() {
  }

  public AccessRequestEdge(AccessRequest node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual access request object.
   */
  public AccessRequest getNode() {
    return node;
  }

  public void setNode(AccessRequest node) {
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
    return "AccessRequestEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestEdge that = (AccessRequestEdge) o;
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
     * The actual access request object.
     */
    private AccessRequest node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public AccessRequestEdge build() {
      AccessRequestEdge result = new AccessRequestEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual access request object.
     */
    public Builder node(AccessRequest node) {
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
