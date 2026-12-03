package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlMatchFilterInput {
  private String search;

  private String dataSource;

  private Integer maxParentDepth;

  public AccessControlMatchFilterInput() {
  }

  public AccessControlMatchFilterInput(String search, String dataSource, Integer maxParentDepth) {
    this.search = search;
    this.dataSource = dataSource;
    this.maxParentDepth = maxParentDepth;
  }

  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  public String getDataSource() {
    return dataSource;
  }

  public void setDataSource(String dataSource) {
    this.dataSource = dataSource;
  }

  public Integer getMaxParentDepth() {
    return maxParentDepth;
  }

  public void setMaxParentDepth(Integer maxParentDepth) {
    this.maxParentDepth = maxParentDepth;
  }

  @Override
  public String toString() {
    return "AccessControlMatchFilterInput{search='" + search + "', dataSource='" + dataSource + "', maxParentDepth='" + maxParentDepth + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlMatchFilterInput that = (AccessControlMatchFilterInput) o;
    return Objects.equals(search, that.search) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(maxParentDepth, that.maxParentDepth);
  }

  @Override
  public int hashCode() {
    return Objects.hash(search, dataSource, maxParentDepth);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String search;

    private String dataSource;

    private Integer maxParentDepth;

    public AccessControlMatchFilterInput build() {
      AccessControlMatchFilterInput result = new AccessControlMatchFilterInput();
      result.search = this.search;
      result.dataSource = this.dataSource;
      result.maxParentDepth = this.maxParentDepth;
      return result;
    }

    public Builder search(String search) {
      this.search = search;
      return this;
    }

    public Builder dataSource(String dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    public Builder maxParentDepth(Integer maxParentDepth) {
      this.maxParentDepth = maxParentDepth;
      return this;
    }
  }
}
