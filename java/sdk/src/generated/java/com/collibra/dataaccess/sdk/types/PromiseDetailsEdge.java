package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class PromiseDetailsEdge {
  private PromiseDetails node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public PromiseDetailsEdge() {
  }

  public PromiseDetailsEdge(PromiseDetails node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  public PromiseDetails getNode() {
    return node;
  }

  public void setNode(PromiseDetails node) {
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
    return "PromiseDetailsEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PromiseDetailsEdge that = (PromiseDetailsEdge) o;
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
    private PromiseDetails node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public PromiseDetailsEdge build() {
      PromiseDetailsEdge result = new PromiseDetailsEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    public Builder node(PromiseDetails node) {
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
