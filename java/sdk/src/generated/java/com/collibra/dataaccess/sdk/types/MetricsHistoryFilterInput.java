package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class MetricsHistoryFilterInput {
  /**
   * The last 90 days when missing.
   */
  private MetricsPeriodInput period;

  /**
   * The history of a data source starts later than the tenant's.
   */
  private String dataSourceId;

  public MetricsHistoryFilterInput() {
  }

  public MetricsHistoryFilterInput(MetricsPeriodInput period, String dataSourceId) {
    this.period = period;
    this.dataSourceId = dataSourceId;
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

  /**
   * The history of a data source starts later than the tenant's.
   */
  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  @Override
  public String toString() {
    return "MetricsHistoryFilterInput{period='" + period + "', dataSourceId='" + dataSourceId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MetricsHistoryFilterInput that = (MetricsHistoryFilterInput) o;
    return Objects.equals(period, that.period) &&
        Objects.equals(dataSourceId, that.dataSourceId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(period, dataSourceId);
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

    /**
     * The history of a data source starts later than the tenant's.
     */
    private String dataSourceId;

    public MetricsHistoryFilterInput build() {
      MetricsHistoryFilterInput result = new MetricsHistoryFilterInput();
      result.period = this.period;
      result.dataSourceId = this.dataSourceId;
      return result;
    }

    /**
     * The last 90 days when missing.
     */
    public Builder period(MetricsPeriodInput period) {
      this.period = period;
      return this;
    }

    /**
     * The history of a data source starts later than the tenant's.
     */
    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }
  }
}
