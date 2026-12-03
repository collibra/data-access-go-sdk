package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class UserInsightsHistoryFilterInput {
  /**
   * The last 90 days when missing.
   */
  private MetricsPeriodInput period;

  private String dataSourceId;

  private GlobalPermission permission;

  public UserInsightsHistoryFilterInput() {
  }

  public UserInsightsHistoryFilterInput(MetricsPeriodInput period, String dataSourceId,
      GlobalPermission permission) {
    this.period = period;
    this.dataSourceId = dataSourceId;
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

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public GlobalPermission getPermission() {
    return permission;
  }

  public void setPermission(GlobalPermission permission) {
    this.permission = permission;
  }

  @Override
  public String toString() {
    return "UserInsightsHistoryFilterInput{period='" + period + "', dataSourceId='" + dataSourceId + "', permission='" + permission + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserInsightsHistoryFilterInput that = (UserInsightsHistoryFilterInput) o;
    return Objects.equals(period, that.period) &&
        Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(permission, that.permission);
  }

  @Override
  public int hashCode() {
    return Objects.hash(period, dataSourceId, permission);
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

    private String dataSourceId;

    private GlobalPermission permission;

    public UserInsightsHistoryFilterInput build() {
      UserInsightsHistoryFilterInput result = new UserInsightsHistoryFilterInput();
      result.period = this.period;
      result.dataSourceId = this.dataSourceId;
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

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder permission(GlobalPermission permission) {
      this.permission = permission;
      return this;
    }
  }
}
