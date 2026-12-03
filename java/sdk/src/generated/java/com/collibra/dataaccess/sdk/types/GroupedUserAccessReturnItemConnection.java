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
 * The connection type for paginated lists of  [GroupedUserAccessReturnItemEdge]({{Types.GroupedUserAccessReturnItemEdge}}).
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class GroupedUserAccessReturnItemConnection implements GroupedUserAccessReturnItemConnectionResult {
  /**
   * The total count of the items. Preferably use limitedCount instead of total as this is not good for performance.
   */
  private Integer total;

  /**
   * The limited count of the items.
   */
  private String limitedCount;

  /**
   * The list of edges containing the actual queried items.
   */
  private List<GroupedUserAccessReturnItemEdge> edges;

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

  public GroupedUserAccessReturnItemConnection() {
  }

  public GroupedUserAccessReturnItemConnection(Integer total, String limitedCount,
      List<GroupedUserAccessReturnItemEdge> edges, PageInfo pageInfo, Integer limit,
      Integer offset) {
    this.total = total;
    this.limitedCount = limitedCount;
    this.edges = edges;
    this.pageInfo = pageInfo;
    this.limit = limit;
    this.offset = offset;
  }

  /**
   * The total count of the items. Preferably use limitedCount instead of total as this is not good for performance.
   */
  public Integer getTotal() {
    return total;
  }

  public void setTotal(Integer total) {
    this.total = total;
  }

  /**
   * The limited count of the items.
   */
  public String getLimitedCount() {
    return limitedCount;
  }

  public void setLimitedCount(String limitedCount) {
    this.limitedCount = limitedCount;
  }

  /**
   * The list of edges containing the actual queried items.
   */
  public List<GroupedUserAccessReturnItemEdge> getEdges() {
    return edges;
  }

  public void setEdges(List<GroupedUserAccessReturnItemEdge> edges) {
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
    return "GroupedUserAccessReturnItemConnection{total='" + total + "', limitedCount='" + limitedCount + "', edges='" + edges + "', pageInfo='" + pageInfo + "', limit='" + limit + "', offset='" + offset + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GroupedUserAccessReturnItemConnection that = (GroupedUserAccessReturnItemConnection) o;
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
     * The total count of the items. Preferably use limitedCount instead of total as this is not good for performance.
     */
    private Integer total;

    /**
     * The limited count of the items.
     */
    private String limitedCount;

    /**
     * The list of edges containing the actual queried items.
     */
    private List<GroupedUserAccessReturnItemEdge> edges;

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

    public GroupedUserAccessReturnItemConnection build() {
      GroupedUserAccessReturnItemConnection result = new GroupedUserAccessReturnItemConnection();
      result.total = this.total;
      result.limitedCount = this.limitedCount;
      result.edges = this.edges;
      result.pageInfo = this.pageInfo;
      result.limit = this.limit;
      result.offset = this.offset;
      return result;
    }

    /**
     * The total count of the items. Preferably use limitedCount instead of total as this is not good for performance.
     */
    public Builder total(Integer total) {
      this.total = total;
      return this;
    }

    /**
     * The limited count of the items.
     */
    public Builder limitedCount(String limitedCount) {
      this.limitedCount = limitedCount;
      return this;
    }

    /**
     * The list of edges containing the actual queried items.
     */
    public Builder edges(List<GroupedUserAccessReturnItemEdge> edges) {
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
