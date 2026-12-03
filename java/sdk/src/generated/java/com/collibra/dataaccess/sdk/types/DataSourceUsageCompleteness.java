package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * How current the usage behind the metrics is for a data source: the least current of its system assets.
 */
@Generated
public class DataSourceUsageCompleteness {
  /**
   * Null when any system asset is not yet known complete, or the data source has none.
   */
  private Instant ingestedThrough;

  /**
   * Null when any system asset is not yet known complete, or the data source has none.
   */
  private Instant servedThrough;

  private UsageFreshnessState state;

  private List<UsageCompleteness> systemAssets;

  public DataSourceUsageCompleteness() {
  }

  public DataSourceUsageCompleteness(Instant ingestedThrough, Instant servedThrough,
      UsageFreshnessState state, List<UsageCompleteness> systemAssets) {
    this.ingestedThrough = ingestedThrough;
    this.servedThrough = servedThrough;
    this.state = state;
    this.systemAssets = systemAssets;
  }

  /**
   * Null when any system asset is not yet known complete, or the data source has none.
   */
  public Instant getIngestedThrough() {
    return ingestedThrough;
  }

  public void setIngestedThrough(Instant ingestedThrough) {
    this.ingestedThrough = ingestedThrough;
  }

  /**
   * Null when any system asset is not yet known complete, or the data source has none.
   */
  public Instant getServedThrough() {
    return servedThrough;
  }

  public void setServedThrough(Instant servedThrough) {
    this.servedThrough = servedThrough;
  }

  public UsageFreshnessState getState() {
    return state;
  }

  public void setState(UsageFreshnessState state) {
    this.state = state;
  }

  public List<UsageCompleteness> getSystemAssets() {
    return systemAssets;
  }

  public void setSystemAssets(List<UsageCompleteness> systemAssets) {
    this.systemAssets = systemAssets;
  }

  @Override
  public String toString() {
    return "DataSourceUsageCompleteness{ingestedThrough='" + ingestedThrough + "', servedThrough='" + servedThrough + "', state='" + state + "', systemAssets='" + systemAssets + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceUsageCompleteness that = (DataSourceUsageCompleteness) o;
    return Objects.equals(ingestedThrough, that.ingestedThrough) &&
        Objects.equals(servedThrough, that.servedThrough) &&
        Objects.equals(state, that.state) &&
        Objects.equals(systemAssets, that.systemAssets);
  }

  @Override
  public int hashCode() {
    return Objects.hash(ingestedThrough, servedThrough, state, systemAssets);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Null when any system asset is not yet known complete, or the data source has none.
     */
    private Instant ingestedThrough;

    /**
     * Null when any system asset is not yet known complete, or the data source has none.
     */
    private Instant servedThrough;

    private UsageFreshnessState state;

    private List<UsageCompleteness> systemAssets;

    public DataSourceUsageCompleteness build() {
      DataSourceUsageCompleteness result = new DataSourceUsageCompleteness();
      result.ingestedThrough = this.ingestedThrough;
      result.servedThrough = this.servedThrough;
      result.state = this.state;
      result.systemAssets = this.systemAssets;
      return result;
    }

    /**
     * Null when any system asset is not yet known complete, or the data source has none.
     */
    public Builder ingestedThrough(Instant ingestedThrough) {
      this.ingestedThrough = ingestedThrough;
      return this;
    }

    /**
     * Null when any system asset is not yet known complete, or the data source has none.
     */
    public Builder servedThrough(Instant servedThrough) {
      this.servedThrough = servedThrough;
      return this;
    }

    public Builder state(UsageFreshnessState state) {
      this.state = state;
      return this;
    }

    public Builder systemAssets(List<UsageCompleteness> systemAssets) {
      this.systemAssets = systemAssets;
      return this;
    }
  }
}
