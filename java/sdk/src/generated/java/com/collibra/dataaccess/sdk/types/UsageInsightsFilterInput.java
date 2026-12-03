package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class UsageInsightsFilterInput {
  private String dataSourceId;

  private String search;

  public UsageInsightsFilterInput() {
  }

  public UsageInsightsFilterInput(String dataSourceId, String search) {
    this.dataSourceId = dataSourceId;
    this.search = search;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  @Override
  public String toString() {
    return "UsageInsightsFilterInput{dataSourceId='" + dataSourceId + "', search='" + search + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UsageInsightsFilterInput that = (UsageInsightsFilterInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(search, that.search);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, search);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private String search;

    public UsageInsightsFilterInput build() {
      UsageInsightsFilterInput result = new UsageInsightsFilterInput();
      result.dataSourceId = this.dataSourceId;
      result.search = this.search;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder search(String search) {
      this.search = search;
      return this;
    }
  }
}
