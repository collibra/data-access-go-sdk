package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [DataSourceConnection]({{Types.DataSourceConnection}})
 */
@Generated
public class DataSourceEdge {
  /**
   * The actual data source.
   */
  private DataSource node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public DataSourceEdge() {
  }

  public DataSourceEdge(DataSource node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual data source.
   */
  public DataSource getNode() {
    return node;
  }

  public void setNode(DataSource node) {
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
    return "DataSourceEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceEdge that = (DataSourceEdge) o;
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
     * The actual data source.
     */
    private DataSource node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public DataSourceEdge build() {
      DataSourceEdge result = new DataSourceEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual data source.
     */
    public Builder node(DataSource node) {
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
