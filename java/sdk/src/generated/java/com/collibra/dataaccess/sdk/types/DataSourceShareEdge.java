package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DataSourceShareEdge {
  private DataSourceShare node;

  private String cursor;

  public DataSourceShareEdge() {
  }

  public DataSourceShareEdge(DataSourceShare node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  public DataSourceShare getNode() {
    return node;
  }

  public void setNode(DataSourceShare node) {
    this.node = node;
  }

  public String getCursor() {
    return cursor;
  }

  public void setCursor(String cursor) {
    this.cursor = cursor;
  }

  @Override
  public String toString() {
    return "DataSourceShareEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceShareEdge that = (DataSourceShareEdge) o;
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
    private DataSourceShare node;

    private String cursor;

    public DataSourceShareEdge build() {
      DataSourceShareEdge result = new DataSourceShareEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    public Builder node(DataSourceShare node) {
      this.node = node;
      return this;
    }

    public Builder cursor(String cursor) {
      this.cursor = cursor;
      return this;
    }
  }
}
