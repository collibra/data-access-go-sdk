package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class QueryHistoryStatementConnection implements QueryHistoryStatementConnectionResult {
  /**
   * The number of statements matching, capped. Only computed when selected.
   */
  private String limitedCount;

  private List<QueryHistoryStatementEdge> edges;

  private PageInfo pageInfo;

  public QueryHistoryStatementConnection() {
  }

  public QueryHistoryStatementConnection(String limitedCount, List<QueryHistoryStatementEdge> edges,
      PageInfo pageInfo) {
    this.limitedCount = limitedCount;
    this.edges = edges;
    this.pageInfo = pageInfo;
  }

  /**
   * The number of statements matching, capped. Only computed when selected.
   */
  public String getLimitedCount() {
    return limitedCount;
  }

  public void setLimitedCount(String limitedCount) {
    this.limitedCount = limitedCount;
  }

  public List<QueryHistoryStatementEdge> getEdges() {
    return edges;
  }

  public void setEdges(List<QueryHistoryStatementEdge> edges) {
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
    return "QueryHistoryStatementConnection{limitedCount='" + limitedCount + "', edges='" + edges + "', pageInfo='" + pageInfo + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryHistoryStatementConnection that = (QueryHistoryStatementConnection) o;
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
     * The number of statements matching, capped. Only computed when selected.
     */
    private String limitedCount;

    private List<QueryHistoryStatementEdge> edges;

    private PageInfo pageInfo;

    public QueryHistoryStatementConnection build() {
      QueryHistoryStatementConnection result = new QueryHistoryStatementConnection();
      result.limitedCount = this.limitedCount;
      result.edges = this.edges;
      result.pageInfo = this.pageInfo;
      return result;
    }

    /**
     * The number of statements matching, capped. Only computed when selected.
     */
    public Builder limitedCount(String limitedCount) {
      this.limitedCount = limitedCount;
      return this;
    }

    public Builder edges(List<QueryHistoryStatementEdge> edges) {
      this.edges = edges;
      return this;
    }

    public Builder pageInfo(PageInfo pageInfo) {
      this.pageInfo = pageInfo;
      return this;
    }
  }
}
