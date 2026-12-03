package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class Count implements CountResult {
  private Integer total;

  private String limitedCount;

  public Count() {
  }

  public Count(Integer total, String limitedCount) {
    this.total = total;
    this.limitedCount = limitedCount;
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

  @Override
  public String toString() {
    return "Count{total='" + total + "', limitedCount='" + limitedCount + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Count that = (Count) o;
    return Objects.equals(total, that.total) &&
        Objects.equals(limitedCount, that.limitedCount);
  }

  @Override
  public int hashCode() {
    return Objects.hash(total, limitedCount);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Integer total;

    private String limitedCount;

    public Count build() {
      Count result = new Count();
      result.total = this.total;
      result.limitedCount = this.limitedCount;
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
  }
}
