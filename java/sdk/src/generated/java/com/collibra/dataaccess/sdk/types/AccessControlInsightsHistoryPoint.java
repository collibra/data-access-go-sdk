package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
public class AccessControlInsightsHistoryPoint {
  private Instant date;

  private int access;

  private Double usage;

  private int exposedUsers;

  private int activeUserCount;

  private Double activeUsers;

  private int idleUsers;

  private Double idleShare;

  private int idleCount;

  private int numQueries;

  public AccessControlInsightsHistoryPoint() {
  }

  public AccessControlInsightsHistoryPoint(Instant date, int access, Double usage, int exposedUsers,
      int activeUserCount, Double activeUsers, int idleUsers, Double idleShare, int idleCount,
      int numQueries) {
    this.date = date;
    this.access = access;
    this.usage = usage;
    this.exposedUsers = exposedUsers;
    this.activeUserCount = activeUserCount;
    this.activeUsers = activeUsers;
    this.idleUsers = idleUsers;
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

  public int getExposedUsers() {
    return exposedUsers;
  }

  public void setExposedUsers(int exposedUsers) {
    this.exposedUsers = exposedUsers;
  }

  public int getActiveUserCount() {
    return activeUserCount;
  }

  public void setActiveUserCount(int activeUserCount) {
    this.activeUserCount = activeUserCount;
  }

  public Double getActiveUsers() {
    return activeUsers;
  }

  public void setActiveUsers(Double activeUsers) {
    this.activeUsers = activeUsers;
  }

  public int getIdleUsers() {
    return idleUsers;
  }

  public void setIdleUsers(int idleUsers) {
    this.idleUsers = idleUsers;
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
    return "AccessControlInsightsHistoryPoint{date='" + date + "', access='" + access + "', usage='" + usage + "', exposedUsers='" + exposedUsers + "', activeUserCount='" + activeUserCount + "', activeUsers='" + activeUsers + "', idleUsers='" + idleUsers + "', idleShare='" + idleShare + "', idleCount='" + idleCount + "', numQueries='" + numQueries + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlInsightsHistoryPoint that = (AccessControlInsightsHistoryPoint) o;
    return Objects.equals(date, that.date) &&
        access == that.access &&
        Objects.equals(usage, that.usage) &&
        exposedUsers == that.exposedUsers &&
        activeUserCount == that.activeUserCount &&
        Objects.equals(activeUsers, that.activeUsers) &&
        idleUsers == that.idleUsers &&
        Objects.equals(idleShare, that.idleShare) &&
        idleCount == that.idleCount &&
        numQueries == that.numQueries;
  }

  @Override
  public int hashCode() {
    return Objects.hash(date, access, usage, exposedUsers, activeUserCount, activeUsers, idleUsers, idleShare, idleCount, numQueries);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Instant date;

    private int access;

    private Double usage;

    private int exposedUsers;

    private int activeUserCount;

    private Double activeUsers;

    private int idleUsers;

    private Double idleShare;

    private int idleCount;

    private int numQueries;

    public AccessControlInsightsHistoryPoint build() {
      AccessControlInsightsHistoryPoint result = new AccessControlInsightsHistoryPoint();
      result.date = this.date;
      result.access = this.access;
      result.usage = this.usage;
      result.exposedUsers = this.exposedUsers;
      result.activeUserCount = this.activeUserCount;
      result.activeUsers = this.activeUsers;
      result.idleUsers = this.idleUsers;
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

    public Builder exposedUsers(int exposedUsers) {
      this.exposedUsers = exposedUsers;
      return this;
    }

    public Builder activeUserCount(int activeUserCount) {
      this.activeUserCount = activeUserCount;
      return this;
    }

    public Builder activeUsers(Double activeUsers) {
      this.activeUsers = activeUsers;
      return this;
    }

    public Builder idleUsers(int idleUsers) {
      this.idleUsers = idleUsers;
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
