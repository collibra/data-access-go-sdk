package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * One point per UTC day with a published snapshot, oldest first.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataObjectInsightsHistory implements DataObjectInsightsHistoryResult {
  private List<DataObjectInsightsHistoryPoint> points;

  public DataObjectInsightsHistory() {
  }

  public DataObjectInsightsHistory(List<DataObjectInsightsHistoryPoint> points) {
    this.points = points;
  }

  public List<DataObjectInsightsHistoryPoint> getPoints() {
    return points;
  }

  public void setPoints(List<DataObjectInsightsHistoryPoint> points) {
    this.points = points;
  }

  @Override
  public String toString() {
    return "DataObjectInsightsHistory{points='" + points + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectInsightsHistory that = (DataObjectInsightsHistory) o;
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
    private List<DataObjectInsightsHistoryPoint> points;

    public DataObjectInsightsHistory build() {
      DataObjectInsightsHistory result = new DataObjectInsightsHistory();
      result.points = this.points;
      return result;
    }

    public Builder points(List<DataObjectInsightsHistoryPoint> points) {
      this.points = points;
      return this;
    }
  }
}
