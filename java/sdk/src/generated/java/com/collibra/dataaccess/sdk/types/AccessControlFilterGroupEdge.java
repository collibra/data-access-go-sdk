package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlFilterGroupEdge {
  private AccessControlFilterGroup node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public AccessControlFilterGroupEdge() {
  }

  public AccessControlFilterGroupEdge(AccessControlFilterGroup node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  public AccessControlFilterGroup getNode() {
    return node;
  }

  public void setNode(AccessControlFilterGroup node) {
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
    return "AccessControlFilterGroupEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFilterGroupEdge that = (AccessControlFilterGroupEdge) o;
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
    private AccessControlFilterGroup node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public AccessControlFilterGroupEdge build() {
      AccessControlFilterGroupEdge result = new AccessControlFilterGroupEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    public Builder node(AccessControlFilterGroup node) {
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
