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
public class DataObjectAccessibilityInformationConnection implements DataObjectAccessibilityInformationConnectionResult {
  private Integer total;

  private String limitedCount;

  private List<DataObjectAccessibilityInformationEdge> edges;

  private PageInfo pageInfo;

  private Integer limit;

  private Integer offset;

  public DataObjectAccessibilityInformationConnection() {
  }

  public DataObjectAccessibilityInformationConnection(Integer total, String limitedCount,
      List<DataObjectAccessibilityInformationEdge> edges, PageInfo pageInfo, Integer limit,
      Integer offset) {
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

  public List<DataObjectAccessibilityInformationEdge> getEdges() {
    return edges;
  }

  public void setEdges(List<DataObjectAccessibilityInformationEdge> edges) {
    this.edges = edges;
  }

  public PageInfo getPageInfo() {
    return pageInfo;
  }

  public void setPageInfo(PageInfo pageInfo) {
    this.pageInfo = pageInfo;
  }

  public Integer getLimit() {
    return limit;
  }

  public void setLimit(Integer limit) {
    this.limit = limit;
  }

  public Integer getOffset() {
    return offset;
  }

  public void setOffset(Integer offset) {
    this.offset = offset;
  }

  @Override
  public String toString() {
    return "DataObjectAccessibilityInformationConnection{total='" + total + "', limitedCount='" + limitedCount + "', edges='" + edges + "', pageInfo='" + pageInfo + "', limit='" + limit + "', offset='" + offset + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectAccessibilityInformationConnection that = (DataObjectAccessibilityInformationConnection) o;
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

    private List<DataObjectAccessibilityInformationEdge> edges;

    private PageInfo pageInfo;

    private Integer limit;

    private Integer offset;

    public DataObjectAccessibilityInformationConnection build() {
      DataObjectAccessibilityInformationConnection result = new DataObjectAccessibilityInformationConnection();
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

    public Builder edges(List<DataObjectAccessibilityInformationEdge> edges) {
      this.edges = edges;
      return this;
    }

    public Builder pageInfo(PageInfo pageInfo) {
      this.pageInfo = pageInfo;
      return this;
    }

    public Builder limit(Integer limit) {
      this.limit = limit;
      return this;
    }

    public Builder offset(Integer offset) {
      this.offset = offset;
      return this;
    }
  }
}
