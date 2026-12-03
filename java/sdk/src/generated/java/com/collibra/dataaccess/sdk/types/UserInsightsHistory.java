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
public class UserInsightsHistory implements UserInsightsHistoryResult {
  private List<UserInsightsHistoryPoint> points;

  public UserInsightsHistory() {
  }

  public UserInsightsHistory(List<UserInsightsHistoryPoint> points) {
    this.points = points;
  }

  public List<UserInsightsHistoryPoint> getPoints() {
    return points;
  }

  public void setPoints(List<UserInsightsHistoryPoint> points) {
    this.points = points;
  }

  @Override
  public String toString() {
    return "UserInsightsHistory{points='" + points + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserInsightsHistory that = (UserInsightsHistory) o;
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
    private List<UserInsightsHistoryPoint> points;

    public UserInsightsHistory build() {
      UserInsightsHistory result = new UserInsightsHistory();
      result.points = this.points;
      return result;
    }

    public Builder points(List<UserInsightsHistoryPoint> points) {
      this.points = points;
      return this;
    }
  }
}
