package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [TagConnection]({{Types.TagConnection}})
 */
@Generated
public class TagEdge {
  /**
   * The actual tag.
   */
  private Tag node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public TagEdge() {
  }

  public TagEdge(Tag node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual tag.
   */
  public Tag getNode() {
    return node;
  }

  public void setNode(Tag node) {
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
    return "TagEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagEdge that = (TagEdge) o;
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
     * The actual tag.
     */
    private Tag node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public TagEdge build() {
      TagEdge result = new TagEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual tag.
     */
    public Builder node(Tag node) {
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
