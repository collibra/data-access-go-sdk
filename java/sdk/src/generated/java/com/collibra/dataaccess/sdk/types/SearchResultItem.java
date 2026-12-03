package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a single search result item.
 */
@Generated
public class SearchResultItem {
  /**
   * The item itself.
   */
  private SearchItem item;

  /**
   * The search match score.
   */
  private Double score;

  public SearchResultItem() {
  }

  public SearchResultItem(SearchItem item, Double score) {
    this.item = item;
    this.score = score;
  }

  /**
   * The item itself.
   */
  public SearchItem getItem() {
    return item;
  }

  public void setItem(SearchItem item) {
    this.item = item;
  }

  /**
   * The search match score.
   */
  public Double getScore() {
    return score;
  }

  public void setScore(Double score) {
    this.score = score;
  }

  @Override
  public String toString() {
    return "SearchResultItem{item='" + item + "', score='" + score + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SearchResultItem that = (SearchResultItem) o;
    return Objects.equals(item, that.item) &&
        Objects.equals(score, that.score);
  }

  @Override
  public int hashCode() {
    return Objects.hash(item, score);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The item itself.
     */
    private SearchItem item;

    /**
     * The search match score.
     */
    private Double score;

    public SearchResultItem build() {
      SearchResultItem result = new SearchResultItem();
      result.item = this.item;
      result.score = this.score;
      return result;
    }

    /**
     * The item itself.
     */
    public Builder item(SearchItem item) {
      this.item = item;
      return this;
    }

    /**
     * The search match score.
     */
    public Builder score(Double score) {
      this.score = score;
      return this;
    }
  }
}
