package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [AccessWhatAccessControlItemConnection]({{Types.AccessWhatAccessControlItemConnection}})
 */
@Generated
public class AccessWhatAccessControlItemEdge {
  /**
   * The actual access control item in the WHAT list.
   */
  private AccessWhatAccessControlItem node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public AccessWhatAccessControlItemEdge() {
  }

  public AccessWhatAccessControlItemEdge(AccessWhatAccessControlItem node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual access control item in the WHAT list.
   */
  public AccessWhatAccessControlItem getNode() {
    return node;
  }

  public void setNode(AccessWhatAccessControlItem node) {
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
    return "AccessWhatAccessControlItemEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessWhatAccessControlItemEdge that = (AccessWhatAccessControlItemEdge) o;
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
     * The actual access control item in the WHAT list.
     */
    private AccessWhatAccessControlItem node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public AccessWhatAccessControlItemEdge build() {
      AccessWhatAccessControlItemEdge result = new AccessWhatAccessControlItemEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual access control item in the WHAT list.
     */
    public Builder node(AccessWhatAccessControlItem node) {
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
