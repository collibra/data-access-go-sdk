package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class QueryHistoryDataObjectEdge {
  private QueryHistoryDataObject node;

  private String cursor;

  public QueryHistoryDataObjectEdge() {
  }

  public QueryHistoryDataObjectEdge(QueryHistoryDataObject node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  public QueryHistoryDataObject getNode() {
    return node;
  }

  public void setNode(QueryHistoryDataObject node) {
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
    return "QueryHistoryDataObjectEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryHistoryDataObjectEdge that = (QueryHistoryDataObjectEdge) o;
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
    private QueryHistoryDataObject node;

    private String cursor;

    public QueryHistoryDataObjectEdge build() {
      QueryHistoryDataObjectEdge result = new QueryHistoryDataObjectEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    public Builder node(QueryHistoryDataObject node) {
      this.node = node;
      return this;
    }

    public Builder cursor(String cursor) {
      this.cursor = cursor;
      return this;
    }
  }
}
