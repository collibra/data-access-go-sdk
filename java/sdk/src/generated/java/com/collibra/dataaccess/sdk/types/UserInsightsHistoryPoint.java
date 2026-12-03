package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
public class UserInsightsHistoryPoint {
  private Instant date;

  private int access;

  private Double usage;

  private Double idleShare;

  private int idleCount;

  private int numQueries;

  public UserInsightsHistoryPoint() {
  }

  public UserInsightsHistoryPoint(Instant date, int access, Double usage, Double idleShare,
      int idleCount, int numQueries) {
    this.date = date;
    this.access = access;
    this.usage = usage;
    this.idleShare = idleShare;
    this.idleCount = idleCount;
    this.numQueries = numQueries;
  }

  public Instant getDate() {
    return date;
  }

  public void setDate(Instant date) {
    this.date = date;
  }

  public int getAccess() {
    return access;
  }

  public void setAccess(int access) {
    this.access = access;
  }

  public Double getUsage() {
    return usage;
  }

  public void setUsage(Double usage) {
    this.usage = usage;
  }

  public Double getIdleShare() {
    return idleShare;
  }

  public void setIdleShare(Double idleShare) {
    this.idleShare = idleShare;
  }

  public int getIdleCount() {
    return idleCount;
  }

  public void setIdleCount(int idleCount) {
    this.idleCount = idleCount;
  }

  public int getNumQueries() {
    return numQueries;
  }

  public void setNumQueries(int numQueries) {
    this.numQueries = numQueries;
  }

  @Override
  public String toString() {
    return "UserInsightsHistoryPoint{date='" + date + "', access='" + access + "', usage='" + usage + "', idleShare='" + idleShare + "', idleCount='" + idleCount + "', numQueries='" + numQueries + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserInsightsHistoryPoint that = (UserInsightsHistoryPoint) o;
    return Objects.equals(date, that.date) &&
        access == that.access &&
        Objects.equals(usage, that.usage) &&
        Objects.equals(idleShare, that.idleShare) &&
        idleCount == that.idleCount &&
        numQueries == that.numQueries;
  }

  @Override
  public int hashCode() {
    return Objects.hash(date, access, usage, idleShare, idleCount, numQueries);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Instant date;

    private int access;

    private Double usage;

    private Double idleShare;

    private int idleCount;

    private int numQueries;

    public UserInsightsHistoryPoint build() {
      UserInsightsHistoryPoint result = new UserInsightsHistoryPoint();
      result.date = this.date;
      result.access = this.access;
      result.usage = this.usage;
      result.idleShare = this.idleShare;
      result.idleCount = this.idleCount;
      result.numQueries = this.numQueries;
      return result;
    }

    public Builder date(Instant date) {
      this.date = date;
      return this;
    }

    public Builder access(int access) {
      this.access = access;
      return this;
    }

    public Builder usage(Double usage) {
      this.usage = usage;
      return this;
    }

    public Builder idleShare(Double idleShare) {
      this.idleShare = idleShare;
      return this;
    }

    public Builder idleCount(int idleCount) {
      this.idleCount = idleCount;
      return this;
    }

    public Builder numQueries(int numQueries) {
      this.numQueries = numQueries;
      return this;
    }
  }
}
