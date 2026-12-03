package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * One point per UTC day with a published snapshot, oldest first. A day without one has no point.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class MetricsHistory implements MetricsHistoryResult {
  private List<MetricsHistoryPoint> points;

  public MetricsHistory() {
  }

  public MetricsHistory(List<MetricsHistoryPoint> points) {
    this.points = points;
  }

  public List<MetricsHistoryPoint> getPoints() {
    return points;
  }

  public void setPoints(List<MetricsHistoryPoint> points) {
    this.points = points;
  }

  @Override
  public String toString() {
    return "MetricsHistory{points='" + points + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MetricsHistory that = (MetricsHistory) o;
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
    private List<MetricsHistoryPoint> points;

    public MetricsHistory build() {
      MetricsHistory result = new MetricsHistory();
      result.points = this.points;
      return result;
    }

    public Builder points(List<MetricsHistoryPoint> points) {
      this.points = points;
      return this;
    }
  }
}
