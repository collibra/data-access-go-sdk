package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [AccessWhatDataObjectItemConnection]({{Types.AccessWhatDataObjectItemConnection}})
 */
@Generated
public class AccessWhatDataObjectItemEdge {
  /**
   * The actual WHAT item for a data object.
   */
  private AccessWhatDataObjectItem node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public AccessWhatDataObjectItemEdge() {
  }

  public AccessWhatDataObjectItemEdge(AccessWhatDataObjectItem node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual WHAT item for a data object.
   */
  public AccessWhatDataObjectItem getNode() {
    return node;
  }

  public void setNode(AccessWhatDataObjectItem node) {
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
    return "AccessWhatDataObjectItemEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessWhatDataObjectItemEdge that = (AccessWhatDataObjectItemEdge) o;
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
     * The actual WHAT item for a data object.
     */
    private AccessWhatDataObjectItem node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public AccessWhatDataObjectItemEdge build() {
      AccessWhatDataObjectItemEdge result = new AccessWhatDataObjectItemEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual WHAT item for a data object.
     */
    public Builder node(AccessWhatDataObjectItem node) {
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
