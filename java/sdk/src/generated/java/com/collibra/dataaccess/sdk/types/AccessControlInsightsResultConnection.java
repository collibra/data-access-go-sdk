package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlInsightsResultConnection implements AccessControlInsightsResultConnectionResult {
  /**
   * Preferably use limitedCount instead.
   */
  private Integer total;

  private String limitedCount;

  private List<AccessControlInsightsResultEdge> edges;

  private PageInfo pageInfo;

  /**
   * The limit used for the query. This can differ from the input limit due to restrictions or defaults.
   */
  private Integer limit;

  /**
   * Only filled in when possible, i.e. when cursors are sequential numbers.
   */
  private Integer offset;

  public AccessControlInsightsResultConnection() {
  }

  public AccessControlInsightsResultConnection(Integer total, String limitedCount,
      List<AccessControlInsightsResultEdge> edges, PageInfo pageInfo, Integer limit,
      Integer offset) {
    this.total = total;
    this.limitedCount = limitedCount;
    this.edges = edges;
    this.pageInfo = pageInfo;
    this.limit = limit;
    this.offset = offset;
  }

  /**
   * Preferably use limitedCount instead.
   */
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

  public List<AccessControlInsightsResultEdge> getEdges() {
    return edges;
  }

  public void setEdges(List<AccessControlInsightsResultEdge> edges) {
    this.edges = edges;
  }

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
   * Only filled in when possible, i.e. when cursors are sequential numbers.
   */
  public Integer getOffset() {
    return offset;
  }

  public void setOffset(Integer offset) {
    this.offset = offset;
  }

  @Override
  public String toString() {
    return "AccessControlInsightsResultConnection{total='" + total + "', limitedCount='" + limitedCount + "', edges='" + edges + "', pageInfo='" + pageInfo + "', limit='" + limit + "', offset='" + offset + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlInsightsResultConnection that = (AccessControlInsightsResultConnection) o;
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
    /**
     * Preferably use limitedCount instead.
     */
    private Integer total;

    private String limitedCount;

    private List<AccessControlInsightsResultEdge> edges;

    private PageInfo pageInfo;

    /**
     * The limit used for the query. This can differ from the input limit due to restrictions or defaults.
     */
    private Integer limit;

    /**
     * Only filled in when possible, i.e. when cursors are sequential numbers.
     */
    private Integer offset;

    public AccessControlInsightsResultConnection build() {
      AccessControlInsightsResultConnection result = new AccessControlInsightsResultConnection();
      result.total = this.total;
      result.limitedCount = this.limitedCount;
      result.edges = this.edges;
      result.pageInfo = this.pageInfo;
      result.limit = this.limit;
      result.offset = this.offset;
      return result;
    }

    /**
     * Preferably use limitedCount instead.
     */
    public Builder total(Integer total) {
      this.total = total;
      return this;
    }

    public Builder limitedCount(String limitedCount) {
      this.limitedCount = limitedCount;
      return this;
    }

    public Builder edges(List<AccessControlInsightsResultEdge> edges) {
      this.edges = edges;
      return this;
    }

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
     * Only filled in when possible, i.e. when cursors are sequential numbers.
     */
    public Builder offset(Integer offset) {
      this.offset = offset;
      return this;
    }
  }
}
