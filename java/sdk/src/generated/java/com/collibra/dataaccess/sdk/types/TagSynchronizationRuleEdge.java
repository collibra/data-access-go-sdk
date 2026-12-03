package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [TagSynchronizationRuleConnection]({{Types.TagSynchronizationRuleConnection}}).
 */
@Generated
public class TagSynchronizationRuleEdge {
  /**
   * The actual rule object.
   */
  private TagSynchronizationRule node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public TagSynchronizationRuleEdge() {
  }

  public TagSynchronizationRuleEdge(TagSynchronizationRule node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual rule object.
   */
  public TagSynchronizationRule getNode() {
    return node;
  }

  public void setNode(TagSynchronizationRule node) {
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
    return "TagSynchronizationRuleEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagSynchronizationRuleEdge that = (TagSynchronizationRuleEdge) o;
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
     * The actual rule object.
     */
    private TagSynchronizationRule node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public TagSynchronizationRuleEdge build() {
      TagSynchronizationRuleEdge result = new TagSynchronizationRuleEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual rule object.
     */
    public Builder node(TagSynchronizationRule node) {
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
