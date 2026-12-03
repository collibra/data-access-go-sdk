package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [SearchResultItemConnection]({{Types.SearchResultItemConnection}})
 */
@Generated
public class SearchResultItemEdge {
  /**
   * The actual search result item.
   */
  private SearchResultItem node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public SearchResultItemEdge() {
  }

  public SearchResultItemEdge(SearchResultItem node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual search result item.
   */
  public SearchResultItem getNode() {
    return node;
  }

  public void setNode(SearchResultItem node) {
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
    return "SearchResultItemEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SearchResultItemEdge that = (SearchResultItemEdge) o;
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
     * The actual search result item.
     */
    private SearchResultItem node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public SearchResultItemEdge build() {
      SearchResultItemEdge result = new SearchResultItemEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual search result item.
     */
    public Builder node(SearchResultItem node) {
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
