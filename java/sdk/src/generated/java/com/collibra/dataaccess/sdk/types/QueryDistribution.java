package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * One bucket of a histogram of entities by how many queries they account for. Averages hide the shape
 * that matters here: a few heavy users and a long tail of near-zero ones average out to something
 * nobody recognises.
 */
@Generated
public class QueryDistribution {
  private int binNumQueries;

  /**
   * The bucket's query-count range, lower bound inclusive.
   */
  private int lowerBound;

  private int upperBound;

  /**
   * Entities falling in this bucket.
   */
  private int count;

  public QueryDistribution() {
  }

  public QueryDistribution(int binNumQueries, int lowerBound, int upperBound, int count) {
    this.binNumQueries = binNumQueries;
    this.lowerBound = lowerBound;
    this.upperBound = upperBound;
    this.count = count;
  }

  public int getBinNumQueries() {
    return binNumQueries;
  }

  public void setBinNumQueries(int binNumQueries) {
    this.binNumQueries = binNumQueries;
  }

  /**
   * The bucket's query-count range, lower bound inclusive.
   */
  public int getLowerBound() {
    return lowerBound;
  }

  public void setLowerBound(int lowerBound) {
    this.lowerBound = lowerBound;
  }

  public int getUpperBound() {
    return upperBound;
  }

  public void setUpperBound(int upperBound) {
    this.upperBound = upperBound;
  }

  /**
   * Entities falling in this bucket.
   */
  public int getCount() {
    return count;
  }

  public void setCount(int count) {
    this.count = count;
  }

  @Override
  public String toString() {
    return "QueryDistribution{binNumQueries='" + binNumQueries + "', lowerBound='" + lowerBound + "', upperBound='" + upperBound + "', count='" + count + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryDistribution that = (QueryDistribution) o;
    return binNumQueries == that.binNumQueries &&
        lowerBound == that.lowerBound &&
        upperBound == that.upperBound &&
        count == that.count;
  }

  @Override
  public int hashCode() {
    return Objects.hash(binNumQueries, lowerBound, upperBound, count);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private int binNumQueries;

    /**
     * The bucket's query-count range, lower bound inclusive.
     */
    private int lowerBound;

    private int upperBound;

    /**
     * Entities falling in this bucket.
     */
    private int count;

    public QueryDistribution build() {
      QueryDistribution result = new QueryDistribution();
      result.binNumQueries = this.binNumQueries;
      result.lowerBound = this.lowerBound;
      result.upperBound = this.upperBound;
      result.count = this.count;
      return result;
    }

    public Builder binNumQueries(int binNumQueries) {
      this.binNumQueries = binNumQueries;
      return this;
    }

    /**
     * The bucket's query-count range, lower bound inclusive.
     */
    public Builder lowerBound(int lowerBound) {
      this.lowerBound = lowerBound;
      return this;
    }

    public Builder upperBound(int upperBound) {
      this.upperBound = upperBound;
      return this;
    }

    /**
     * Entities falling in this bucket.
     */
    public Builder count(int count) {
      this.count = count;
      return this;
    }
  }
}
