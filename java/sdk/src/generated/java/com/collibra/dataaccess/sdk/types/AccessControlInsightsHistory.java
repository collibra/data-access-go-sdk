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
public class AccessControlInsightsHistory implements AccessControlInsightsHistoryResult {
  private List<AccessControlInsightsHistoryPoint> points;

  public AccessControlInsightsHistory() {
  }

  public AccessControlInsightsHistory(List<AccessControlInsightsHistoryPoint> points) {
    this.points = points;
  }

  public List<AccessControlInsightsHistoryPoint> getPoints() {
    return points;
  }

  public void setPoints(List<AccessControlInsightsHistoryPoint> points) {
    this.points = points;
  }

  @Override
  public String toString() {
    return "AccessControlInsightsHistory{points='" + points + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlInsightsHistory that = (AccessControlInsightsHistory) o;
    return Objects.equals(points, that.points);
  }

  @Override
  public int hashCode() {
    return Objects.hash(points);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<AccessControlInsightsHistoryPoint> points;

    public AccessControlInsightsHistory build() {
      AccessControlInsightsHistory result = new AccessControlInsightsHistory();
      result.points = this.points;
      return result;
    }

    public Builder points(List<AccessControlInsightsHistoryPoint> points) {
      this.points = points;
      return this;
    }
  }
}
