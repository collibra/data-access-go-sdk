package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * The connection type for paginated lists of [IssueConnection]({{Types.IssueConnection}}).
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class IssueConnection implements IssueConnectionResult {
  private Integer total;

  private String limitedCount;

  private List<IssueEdge> edges;

  /**
   * Pagination information for the retrieved items.
   */
  private PageInfo pageInfo;

  /**
   * The limit used for the query. This can differ from the input limit due to restrictions or defaults.
   */
  private Integer limit;

  /**
   * The offset that was used. This will only be filled in if possible (when cursors are sequential numbers).
   */
  private Integer offset;

  public IssueConnection() {
  }

  public IssueConnection(Integer total, String limitedCount, List<IssueEdge> edges,
      PageInfo pageInfo, Integer limit, Integer offset) {
    this.total = total;
    this.limitedCount = limitedCount;
    this.edges = edges;
    this.pageInfo = pageInfo;
    this.limit = limit;
    this.offset = offset;
  }

  public Integer getTotal() {
    return total;
  }

  public void setTotal(Integer total) {
    this.total = total;
  }

  public String getLimitedCount() {
    return limitedCount;
  }

  public void setLimitedCount(String limitedCount) {
    this.limitedCount = limitedCount;
  }

  public List<IssueEdge> getEdges() {
    return edges;
  }

  public void setEdges(List<IssueEdge> edges) {
    this.edges = edges;
  }

  /**
   * Pagination information for the retrieved items.
   */
  public PageInfo getPageInfo() {
    return pageInfo;
  }

  public void setPageInfo(PageInfo pageInfo) {
    this.pageInfo = pageInfo;
  }

  /**
   * The limit used for the query. This can differ from the input limit due to restrictions or defaults.
   */
  public Integer getLimit() {
    return limit;
  }

  public void setLimit(Integer limit) {
    this.limit = limit;
  }

  /**
   * The offset that was used. This will only be filled in if possible (when cursors are sequential numbers).
   */
  public Integer getOffset() {
    return offset;
  }

  public void setOffset(Integer offset) {
    this.offset = offset;
  }

  @Override
  public String toString() {
    return "IssueConnection{total='" + total + "', limitedCount='" + limitedCount + "', edges='" + edges + "', pageInfo='" + pageInfo + "', limit='" + limit + "', offset='" + offset + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    IssueConnection that = (IssueConnection) o;
    return Objects.equals(total, that.total) &&
        Objects.equals(limitedCount, that.limitedCount) &&
        Objects.equals(edges, that.edges) &&
        Objects.equals(pageInfo, that.pageInfo) &&
        Objects.equals(limit, that.limit) &&
        Objects.equals(offset, that.offset);
  }

  @Override
  public int hashCode() {
    return Objects.hash(total, limitedCount, edges, pageInfo, limit, offset);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Integer total;

    private String limitedCount;

    private List<IssueEdge> edges;

    /**
     * Pagination information for the retrieved items.
     */
    private PageInfo pageInfo;

    /**
     * The limit used for the query. This can differ from the input limit due to restrictions or defaults.
     */
    private Integer limit;

    /**
     * The offset that was used. This will only be filled in if possible (when cursors are sequential numbers).
     */
    private Integer offset;

    public IssueConnection build() {
      IssueConnection result = new IssueConnection();
      result.total = this.total;
      result.limitedCount = this.limitedCount;
      result.edges = this.edges;
      result.pageInfo = this.pageInfo;
      result.limit = this.limit;
      result.offset = this.offset;
      return result;
    }

    public Builder total(Integer total) {
      this.total = total;
      return this;
    }

    public Builder limitedCount(String limitedCount) {
      this.limitedCount = limitedCount;
      return this;
    }

    public Builder edges(List<IssueEdge> edges) {
      this.edges = edges;
      return this;
    }

    /**
     * Pagination information for the retrieved items.
     */
    public Builder pageInfo(PageInfo pageInfo) {
      this.pageInfo = pageInfo;
      return this;
    }

    /**
     * The limit used for the query. This can differ from the input limit due to restrictions or defaults.
     */
    public Builder limit(Integer limit) {
      this.limit = limit;
      return this;
    }

    /**
     * The offset that was used. This will only be filled in if possible (when cursors are sequential numbers).
     */
    public Builder offset(Integer offset) {
      this.offset = offset;
      return this;
    }
  }
}
