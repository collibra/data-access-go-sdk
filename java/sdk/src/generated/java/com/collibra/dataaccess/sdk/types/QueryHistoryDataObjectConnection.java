package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * A page can hold fewer objects than requested while pageInfo.hasNextPage is true.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class QueryHistoryDataObjectConnection implements QueryHistoryDataObjectConnectionResult {
  /**
   * Always null: the count of the data usage harvester also holds objects without a data object here.
   */
  private String limitedCount;

  private List<QueryHistoryDataObjectEdge> edges;

  private PageInfo pageInfo;

  public QueryHistoryDataObjectConnection() {
  }

  public QueryHistoryDataObjectConnection(String limitedCount,
      List<QueryHistoryDataObjectEdge> edges, PageInfo pageInfo) {
    this.limitedCount = limitedCount;
    this.edges = edges;
    this.pageInfo = pageInfo;
  }

  /**
   * Always null: the count of the data usage harvester also holds objects without a data object here.
   */
  public String getLimitedCount() {
    return limitedCount;
  }

  public void setLimitedCount(String limitedCount) {
    this.limitedCount = limitedCount;
  }

  public List<QueryHistoryDataObjectEdge> getEdges() {
    return edges;
  }

  public void setEdges(List<QueryHistoryDataObjectEdge> edges) {
    this.edges = edges;
  }

  public PageInfo getPageInfo() {
    return pageInfo;
  }

  public void setPageInfo(PageInfo pageInfo) {
    this.pageInfo = pageInfo;
  }

  @Override
  public String toString() {
    return "QueryHistoryDataObjectConnection{limitedCount='" + limitedCount + "', edges='" + edges + "', pageInfo='" + pageInfo + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryHistoryDataObjectConnection that = (QueryHistoryDataObjectConnection) o;
    return Objects.equals(limitedCount, that.limitedCount) &&
        Objects.equals(edges, that.edges) &&
        Objects.equals(pageInfo, that.pageInfo);
  }

  @Override
  public int hashCode() {
    return Objects.hash(limitedCount, edges, pageInfo);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Always null: the count of the data usage harvester also holds objects without a data object here.
     */
    private String limitedCount;

    private List<QueryHistoryDataObjectEdge> edges;

    private PageInfo pageInfo;

    public QueryHistoryDataObjectConnection build() {
      QueryHistoryDataObjectConnection result = new QueryHistoryDataObjectConnection();
      result.limitedCount = this.limitedCount;
      result.edges = this.edges;
      result.pageInfo = this.pageInfo;
      return result;
    }

    /**
     * Always null: the count of the data usage harvester also holds objects without a data object here.
     */
    public Builder limitedCount(String limitedCount) {
      this.limitedCount = limitedCount;
      return this;
    }

    public Builder edges(List<QueryHistoryDataObjectEdge> edges) {
      this.edges = edges;
      return this;
    }

    public Builder pageInfo(PageInfo pageInfo) {
      this.pageInfo = pageInfo;
      return this;
    }
  }
}
