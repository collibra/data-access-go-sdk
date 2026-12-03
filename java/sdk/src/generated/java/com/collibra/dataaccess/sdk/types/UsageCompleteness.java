package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * How current the usage behind the metrics is for one system asset.
 */
@Generated
public class UsageCompleteness {
  /**
   * The Collibra system asset whose harvested usage this describes.
   */
  private String systemAssetId;

  /**
   * Every usage before this instant is stored, or null when not yet known.
   */
  private Instant ingestedThrough;

  /**
   * Every usage before this instant is reflected in the metrics currently shown, or null when not yet known.
   */
  private Instant servedThrough;

  private UsageFreshnessState state;

  public UsageCompleteness() {
  }

  public UsageCompleteness(String systemAssetId, Instant ingestedThrough, Instant servedThrough,
      UsageFreshnessState state) {
    this.systemAssetId = systemAssetId;
    this.ingestedThrough = ingestedThrough;
    this.servedThrough = servedThrough;
    this.state = state;
  }

  /**
   * The Collibra system asset whose harvested usage this describes.
   */
  public String getSystemAssetId() {
    return systemAssetId;
  }

  public void setSystemAssetId(String systemAssetId) {
    this.systemAssetId = systemAssetId;
  }

  /**
   * Every usage before this instant is stored, or null when not yet known.
   */
  public Instant getIngestedThrough() {
    return ingestedThrough;
  }

  public void setIngestedThrough(Instant ingestedThrough) {
    this.ingestedThrough = ingestedThrough;
  }

  /**
   * Every usage before this instant is reflected in the metrics currently shown, or null when not yet known.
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

  @Override
  public String toString() {
    return "UsageCompleteness{systemAssetId='" + systemAssetId + "', ingestedThrough='" + ingestedThrough + "', servedThrough='" + servedThrough + "', state='" + state + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UsageCompleteness that = (UsageCompleteness) o;
    return Objects.equals(systemAssetId, that.systemAssetId) &&
        Objects.equals(ingestedThrough, that.ingestedThrough) &&
        Objects.equals(servedThrough, that.servedThrough) &&
        Objects.equals(state, that.state);
  }

  @Override
  public int hashCode() {
    return Objects.hash(systemAssetId, ingestedThrough, servedThrough, state);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The Collibra system asset whose harvested usage this describes.
     */
    private String systemAssetId;

    /**
     * Every usage before this instant is stored, or null when not yet known.
     */
    private Instant ingestedThrough;

    /**
     * Every usage before this instant is reflected in the metrics currently shown, or null when not yet known.
     */
    private Instant servedThrough;

    private UsageFreshnessState state;

    public UsageCompleteness build() {
      UsageCompleteness result = new UsageCompleteness();
      result.systemAssetId = this.systemAssetId;
      result.ingestedThrough = this.ingestedThrough;
      result.servedThrough = this.servedThrough;
      result.state = this.state;
      return result;
    }

    /**
     * The Collibra system asset whose harvested usage this describes.
     */
    public Builder systemAssetId(String systemAssetId) {
      this.systemAssetId = systemAssetId;
      return this;
    }

    /**
     * Every usage before this instant is stored, or null when not yet known.
     */
    public Builder ingestedThrough(Instant ingestedThrough) {
      this.ingestedThrough = ingestedThrough;
      return this;
    }

    /**
     * Every usage before this instant is reflected in the metrics currently shown, or null when not yet known.
     */
    public Builder servedThrough(Instant servedThrough) {
      this.servedThrough = servedThrough;
      return this;
    }

    public Builder state(UsageFreshnessState state) {
      this.state = state;
      return this;
    }
  }
}
