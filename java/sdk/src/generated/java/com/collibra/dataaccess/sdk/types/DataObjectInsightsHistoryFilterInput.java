package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DataObjectInsightsHistoryFilterInput {
  /**
   * The last 90 days when missing.
   */
  private MetricsPeriodInput period;

  private GlobalPermission permission;

  public DataObjectInsightsHistoryFilterInput() {
  }

  public DataObjectInsightsHistoryFilterInput(MetricsPeriodInput period,
      GlobalPermission permission) {
    this.period = period;
    this.permission = permission;
  }

  /**
   * The last 90 days when missing.
   */
  public MetricsPeriodInput getPeriod() {
    return period;
  }

  public void setPeriod(MetricsPeriodInput period) {
    this.period = period;
  }

  public GlobalPermission getPermission() {
    return permission;
  }

  public void setPermission(GlobalPermission permission) {
    this.permission = permission;
  }

  @Override
  public String toString() {
    return "DataObjectInsightsHistoryFilterInput{period='" + period + "', permission='" + permission + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectInsightsHistoryFilterInput that = (DataObjectInsightsHistoryFilterInput) o;
    return Objects.equals(period, that.period) &&
        Objects.equals(permission, that.permission);
  }

  @Override
  public int hashCode() {
    return Objects.hash(period, permission);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The last 90 days when missing.
     */
    private MetricsPeriodInput period;

    private GlobalPermission permission;

    public DataObjectInsightsHistoryFilterInput build() {
      DataObjectInsightsHistoryFilterInput result = new DataObjectInsightsHistoryFilterInput();
      result.period = this.period;
      result.permission = this.permission;
      return result;
    }

    /**
     * The last 90 days when missing.
     */
    public Builder period(MetricsPeriodInput period) {
      this.period = period;
      return this;
    }

    public Builder permission(GlobalPermission permission) {
      this.permission = permission;
      return this;
    }
  }
}
