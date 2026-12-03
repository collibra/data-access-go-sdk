package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [TagValueConnection]({{Types.TagValueConnection}})
 */
@Generated
public class TagValueEdge {
  /**
   * The actual string value of the tag.
   */
  private String node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public TagValueEdge() {
  }

  public TagValueEdge(String node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual string value of the tag.
   */
  public String getNode() {
    return node;
  }

  public void setNode(String node) {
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
    return "TagValueEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagValueEdge that = (TagValueEdge) o;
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
     * The actual string value of the tag.
     */
    private String node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public TagValueEdge build() {
      TagValueEdge result = new TagValueEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual string value of the tag.
     */
    public Builder node(String node) {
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
