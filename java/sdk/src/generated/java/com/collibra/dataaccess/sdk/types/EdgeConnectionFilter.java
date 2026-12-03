package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class EdgeConnectionFilter {
  private String dataSourceType;

  public EdgeConnectionFilter() {
  }

  public EdgeConnectionFilter(String dataSourceType) {
    this.dataSourceType = dataSourceType;
  }

  public String getDataSourceType() {
    return dataSourceType;
  }

  public void setDataSourceType(String dataSourceType) {
    this.dataSourceType = dataSourceType;
  }

  @Override
  public String toString() {
    return "EdgeConnectionFilter{dataSourceType='" + dataSourceType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeConnectionFilter that = (EdgeConnectionFilter) o;
    return Objects.equals(dataSourceType, that.dataSourceType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceType;

    public EdgeConnectionFilter build() {
      EdgeConnectionFilter result = new EdgeConnectionFilter();
      result.dataSourceType = this.dataSourceType;
      return result;
    }

    public Builder dataSourceType(String dataSourceType) {
      this.dataSourceType = dataSourceType;
      return this;
    }
  }
}
