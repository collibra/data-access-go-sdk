package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [CommonWhatColumnConnection]({{Types.CommonWhatColumnConnection}})
 */
@Generated
public class CommonWhatColumnEdge {
  /**
   * The common column.
   */
  private CommonWhatColumn node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public CommonWhatColumnEdge() {
  }

  public CommonWhatColumnEdge(CommonWhatColumn node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The common column.
   */
  public CommonWhatColumn getNode() {
    return node;
  }

  public void setNode(CommonWhatColumn node) {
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
    return "CommonWhatColumnEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CommonWhatColumnEdge that = (CommonWhatColumnEdge) o;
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
     * The common column.
     */
    private CommonWhatColumn node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public CommonWhatColumnEdge build() {
      CommonWhatColumnEdge result = new CommonWhatColumnEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The common column.
     */
    public Builder node(CommonWhatColumn node) {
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
