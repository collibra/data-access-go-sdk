package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Selects the snapshots computed at or after from and before to. A missing bound is the edge of the history.
 */
@Generated
public class MetricsPeriodInput {
  private Instant from;

  private Instant to;

  public MetricsPeriodInput() {
  }

  public MetricsPeriodInput(Instant from, Instant to) {
    this.from = from;
    this.to = to;
  }

  public Instant getFrom() {
    return from;
  }

  public void setFrom(Instant from) {
    this.from = from;
  }

  public Instant getTo() {
    return to;
  }

  public void setTo(Instant to) {
    this.to = to;
  }

  @Override
  public String toString() {
    return "MetricsPeriodInput{from='" + from + "', to='" + to + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MetricsPeriodInput that = (MetricsPeriodInput) o;
    return Objects.equals(from, that.from) &&
        Objects.equals(to, that.to);
  }

  @Override
  public int hashCode() {
    return Objects.hash(from, to);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Instant from;

    private Instant to;

    public MetricsPeriodInput build() {
      MetricsPeriodInput result = new MetricsPeriodInput();
      result.from = this.from;
      result.to = this.to;
      return result;
    }

    public Builder from(Instant from) {
      this.from = from;
      return this;
    }

    public Builder to(Instant to) {
      this.to = to;
      return this;
    }
  }
}
