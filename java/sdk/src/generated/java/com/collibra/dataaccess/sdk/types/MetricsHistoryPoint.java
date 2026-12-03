package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
public class MetricsHistoryPoint {
  private Instant date;

  private Instant computedAt;

  private Instant usageFrom;

  private Instant usageTo;

  private InactiveAndTotal numberUnusedAndTotalAccessControls;

  private InactiveAndTotal numberUnreadAndTotalDataObjects;

  private InactiveAndTotal numberInactiveAndTotalUsersWithAccess;

  /**
   * Null when filtered to a data source.
   */
  private InactiveAndTotal numberUsersWithAccess;

  private InactiveAndTotal numberUnreadAndGrantedDataObjects;

  private InactiveAndTotal numberUnusedAndTotalGrantedPairs;

  private Double averageAccessPerUser;

  public MetricsHistoryPoint() {
  }

  public MetricsHistoryPoint(Instant date, Instant computedAt, Instant usageFrom, Instant usageTo,
      InactiveAndTotal numberUnusedAndTotalAccessControls,
      InactiveAndTotal numberUnreadAndTotalDataObjects,
      InactiveAndTotal numberInactiveAndTotalUsersWithAccess,
      InactiveAndTotal numberUsersWithAccess, InactiveAndTotal numberUnreadAndGrantedDataObjects,
      InactiveAndTotal numberUnusedAndTotalGrantedPairs, Double averageAccessPerUser) {
    this.date = date;
    this.computedAt = computedAt;
    this.usageFrom = usageFrom;
    this.usageTo = usageTo;
    this.numberUnusedAndTotalAccessControls = numberUnusedAndTotalAccessControls;
    this.numberUnreadAndTotalDataObjects = numberUnreadAndTotalDataObjects;
    this.numberInactiveAndTotalUsersWithAccess = numberInactiveAndTotalUsersWithAccess;
    this.numberUsersWithAccess = numberUsersWithAccess;
    this.numberUnreadAndGrantedDataObjects = numberUnreadAndGrantedDataObjects;
    this.numberUnusedAndTotalGrantedPairs = numberUnusedAndTotalGrantedPairs;
    this.averageAccessPerUser = averageAccessPerUser;
  }

  public Instant getDate() {
    return date;
  }

  public void setDate(Instant date) {
    this.date = date;
  }

  public Instant getComputedAt() {
    return computedAt;
  }

  public void setComputedAt(Instant computedAt) {
    this.computedAt = computedAt;
  }

  public Instant getUsageFrom() {
    return usageFrom;
  }

  public void setUsageFrom(Instant usageFrom) {
    this.usageFrom = usageFrom;
  }

  public Instant getUsageTo() {
    return usageTo;
  }

  public void setUsageTo(Instant usageTo) {
    this.usageTo = usageTo;
  }

  public InactiveAndTotal getNumberUnusedAndTotalAccessControls() {
    return numberUnusedAndTotalAccessControls;
  }

  public void setNumberUnusedAndTotalAccessControls(
      InactiveAndTotal numberUnusedAndTotalAccessControls) {
    this.numberUnusedAndTotalAccessControls = numberUnusedAndTotalAccessControls;
  }

  public InactiveAndTotal getNumberUnreadAndTotalDataObjects() {
    return numberUnreadAndTotalDataObjects;
  }

  public void setNumberUnreadAndTotalDataObjects(InactiveAndTotal numberUnreadAndTotalDataObjects) {
    this.numberUnreadAndTotalDataObjects = numberUnreadAndTotalDataObjects;
  }

  public InactiveAndTotal getNumberInactiveAndTotalUsersWithAccess() {
    return numberInactiveAndTotalUsersWithAccess;
  }

  public void setNumberInactiveAndTotalUsersWithAccess(
      InactiveAndTotal numberInactiveAndTotalUsersWithAccess) {
    this.numberInactiveAndTotalUsersWithAccess = numberInactiveAndTotalUsersWithAccess;
  }

  /**
   * Null when filtered to a data source.
   */
  public InactiveAndTotal getNumberUsersWithAccess() {
    return numberUsersWithAccess;
  }

  public void setNumberUsersWithAccess(InactiveAndTotal numberUsersWithAccess) {
    this.numberUsersWithAccess = numberUsersWithAccess;
  }

  public InactiveAndTotal getNumberUnreadAndGrantedDataObjects() {
    return numberUnreadAndGrantedDataObjects;
  }

  public void setNumberUnreadAndGrantedDataObjects(
      InactiveAndTotal numberUnreadAndGrantedDataObjects) {
    this.numberUnreadAndGrantedDataObjects = numberUnreadAndGrantedDataObjects;
  }

  public InactiveAndTotal getNumberUnusedAndTotalGrantedPairs() {
    return numberUnusedAndTotalGrantedPairs;
  }

  public void setNumberUnusedAndTotalGrantedPairs(
      InactiveAndTotal numberUnusedAndTotalGrantedPairs) {
    this.numberUnusedAndTotalGrantedPairs = numberUnusedAndTotalGrantedPairs;
  }

  public Double getAverageAccessPerUser() {
    return averageAccessPerUser;
  }

  public void setAverageAccessPerUser(Double averageAccessPerUser) {
    this.averageAccessPerUser = averageAccessPerUser;
  }

  @Override
  public String toString() {
    return "MetricsHistoryPoint{date='" + date + "', computedAt='" + computedAt + "', usageFrom='" + usageFrom + "', usageTo='" + usageTo + "', numberUnusedAndTotalAccessControls='" + numberUnusedAndTotalAccessControls + "', numberUnreadAndTotalDataObjects='" + numberUnreadAndTotalDataObjects + "', numberInactiveAndTotalUsersWithAccess='" + numberInactiveAndTotalUsersWithAccess + "', numberUsersWithAccess='" + numberUsersWithAccess + "', numberUnreadAndGrantedDataObjects='" + numberUnreadAndGrantedDataObjects + "', numberUnusedAndTotalGrantedPairs='" + numberUnusedAndTotalGrantedPairs + "', averageAccessPerUser='" + averageAccessPerUser + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MetricsHistoryPoint that = (MetricsHistoryPoint) o;
    return Objects.equals(date, that.date) &&
        Objects.equals(computedAt, that.computedAt) &&
        Objects.equals(usageFrom, that.usageFrom) &&
        Objects.equals(usageTo, that.usageTo) &&
        Objects.equals(numberUnusedAndTotalAccessControls, that.numberUnusedAndTotalAccessControls) &&
        Objects.equals(numberUnreadAndTotalDataObjects, that.numberUnreadAndTotalDataObjects) &&
        Objects.equals(numberInactiveAndTotalUsersWithAccess, that.numberInactiveAndTotalUsersWithAccess) &&
        Objects.equals(numberUsersWithAccess, that.numberUsersWithAccess) &&
        Objects.equals(numberUnreadAndGrantedDataObjects, that.numberUnreadAndGrantedDataObjects) &&
        Objects.equals(numberUnusedAndTotalGrantedPairs, that.numberUnusedAndTotalGrantedPairs) &&
        Objects.equals(averageAccessPerUser, that.averageAccessPerUser);
  }

  @Override
  public int hashCode() {
    return Objects.hash(date, computedAt, usageFrom, usageTo, numberUnusedAndTotalAccessControls, numberUnreadAndTotalDataObjects, numberInactiveAndTotalUsersWithAccess, numberUsersWithAccess, numberUnreadAndGrantedDataObjects, numberUnusedAndTotalGrantedPairs, averageAccessPerUser);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Instant date;

    private Instant computedAt;

    private Instant usageFrom;

    private Instant usageTo;

    private InactiveAndTotal numberUnusedAndTotalAccessControls;

    private InactiveAndTotal numberUnreadAndTotalDataObjects;

    private InactiveAndTotal numberInactiveAndTotalUsersWithAccess;

    /**
     * Null when filtered to a data source.
     */
    private InactiveAndTotal numberUsersWithAccess;

    private InactiveAndTotal numberUnreadAndGrantedDataObjects;

    private InactiveAndTotal numberUnusedAndTotalGrantedPairs;

    private Double averageAccessPerUser;

    public MetricsHistoryPoint build() {
      MetricsHistoryPoint result = new MetricsHistoryPoint();
      result.date = this.date;
      result.computedAt = this.computedAt;
      result.usageFrom = this.usageFrom;
      result.usageTo = this.usageTo;
      result.numberUnusedAndTotalAccessControls = this.numberUnusedAndTotalAccessControls;
      result.numberUnreadAndTotalDataObjects = this.numberUnreadAndTotalDataObjects;
      result.numberInactiveAndTotalUsersWithAccess = this.numberInactiveAndTotalUsersWithAccess;
      result.numberUsersWithAccess = this.numberUsersWithAccess;
      result.numberUnreadAndGrantedDataObjects = this.numberUnreadAndGrantedDataObjects;
      result.numberUnusedAndTotalGrantedPairs = this.numberUnusedAndTotalGrantedPairs;
      result.averageAccessPerUser = this.averageAccessPerUser;
      return result;
    }

    public Builder date(Instant date) {
      this.date = date;
      return this;
    }

    public Builder computedAt(Instant computedAt) {
      this.computedAt = computedAt;
      return this;
    }

    public Builder usageFrom(Instant usageFrom) {
      this.usageFrom = usageFrom;
      return this;
    }

    public Builder usageTo(Instant usageTo) {
      this.usageTo = usageTo;
      return this;
    }

    public Builder numberUnusedAndTotalAccessControls(
        InactiveAndTotal numberUnusedAndTotalAccessControls) {
      this.numberUnusedAndTotalAccessControls = numberUnusedAndTotalAccessControls;
      return this;
    }

    public Builder numberUnreadAndTotalDataObjects(
        InactiveAndTotal numberUnreadAndTotalDataObjects) {
      this.numberUnreadAndTotalDataObjects = numberUnreadAndTotalDataObjects;
      return this;
    }

    public Builder numberInactiveAndTotalUsersWithAccess(
        InactiveAndTotal numberInactiveAndTotalUsersWithAccess) {
      this.numberInactiveAndTotalUsersWithAccess = numberInactiveAndTotalUsersWithAccess;
      return this;
    }

    /**
     * Null when filtered to a data source.
     */
    public Builder numberUsersWithAccess(InactiveAndTotal numberUsersWithAccess) {
      this.numberUsersWithAccess = numberUsersWithAccess;
      return this;
    }

    public Builder numberUnreadAndGrantedDataObjects(
        InactiveAndTotal numberUnreadAndGrantedDataObjects) {
      this.numberUnreadAndGrantedDataObjects = numberUnreadAndGrantedDataObjects;
      return this;
    }

    public Builder numberUnusedAndTotalGrantedPairs(
        InactiveAndTotal numberUnusedAndTotalGrantedPairs) {
      this.numberUnusedAndTotalGrantedPairs = numberUnusedAndTotalGrantedPairs;
      return this;
    }

    public Builder averageAccessPerUser(Double averageAccessPerUser) {
      this.averageAccessPerUser = averageAccessPerUser;
      return this;
    }
  }
}
