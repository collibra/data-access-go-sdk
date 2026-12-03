package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class QueryHistoryOrderByInput {
  private Sort startTime;

  public QueryHistoryOrderByInput() {
  }

  public QueryHistoryOrderByInput(Sort startTime) {
    this.startTime = startTime;
  }

  public Sort getStartTime() {
    return startTime;
  }

  public void setStartTime(Sort startTime) {
    this.startTime = startTime;
  }

  @Override
  public String toString() {
    return "QueryHistoryOrderByInput{startTime='" + startTime + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryHistoryOrderByInput that = (QueryHistoryOrderByInput) o;
    return Objects.equals(startTime, that.startTime);
  }

  @Override
  public int hashCode() {
    return Objects.hash(startTime);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort startTime;

    public QueryHistoryOrderByInput build() {
      QueryHistoryOrderByInput result = new QueryHistoryOrderByInput();
      result.startTime = this.startTime;
      return result;
    }

    public Builder startTime(Sort startTime) {
      this.startTime = startTime;
      return this;
    }
  }
}
