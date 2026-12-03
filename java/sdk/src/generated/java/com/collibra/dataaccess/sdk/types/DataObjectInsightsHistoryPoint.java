package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
public class DataObjectInsightsHistoryPoint {
  private Instant date;

  private int usersWithAccess;

  private int activeUserCount;

  private Double activeUsers;

  private int numQueries;

  private Instant lastUsed;

  public DataObjectInsightsHistoryPoint() {
  }

  public DataObjectInsightsHistoryPoint(Instant date, int usersWithAccess, int activeUserCount,
      Double activeUsers, int numQueries, Instant lastUsed) {
    this.date = date;
    this.usersWithAccess = usersWithAccess;
    this.activeUserCount = activeUserCount;
    this.activeUsers = activeUsers;
    this.numQueries = numQueries;
    this.lastUsed = lastUsed;
  }

  public Instant getDate() {
    return date;
  }

  public void setDate(Instant date) {
    this.date = date;
  }

  public int getUsersWithAccess() {
    return usersWithAccess;
  }

  public void setUsersWithAccess(int usersWithAccess) {
    this.usersWithAccess = usersWithAccess;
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

  public int getNumQueries() {
    return numQueries;
  }

  public void setNumQueries(int numQueries) {
    this.numQueries = numQueries;
  }

  public Instant getLastUsed() {
    return lastUsed;
  }

  public void setLastUsed(Instant lastUsed) {
    this.lastUsed = lastUsed;
  }

  @Override
  public String toString() {
    return "DataObjectInsightsHistoryPoint{date='" + date + "', usersWithAccess='" + usersWithAccess + "', activeUserCount='" + activeUserCount + "', activeUsers='" + activeUsers + "', numQueries='" + numQueries + "', lastUsed='" + lastUsed + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectInsightsHistoryPoint that = (DataObjectInsightsHistoryPoint) o;
    return Objects.equals(date, that.date) &&
        usersWithAccess == that.usersWithAccess &&
        activeUserCount == that.activeUserCount &&
        Objects.equals(activeUsers, that.activeUsers) &&
        numQueries == that.numQueries &&
        Objects.equals(lastUsed, that.lastUsed);
  }

  @Override
  public int hashCode() {
    return Objects.hash(date, usersWithAccess, activeUserCount, activeUsers, numQueries, lastUsed);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Instant date;

    private int usersWithAccess;

    private int activeUserCount;

    private Double activeUsers;

    private int numQueries;

    private Instant lastUsed;

    public DataObjectInsightsHistoryPoint build() {
      DataObjectInsightsHistoryPoint result = new DataObjectInsightsHistoryPoint();
      result.date = this.date;
      result.usersWithAccess = this.usersWithAccess;
      result.activeUserCount = this.activeUserCount;
      result.activeUsers = this.activeUsers;
      result.numQueries = this.numQueries;
      result.lastUsed = this.lastUsed;
      return result;
    }

    public Builder date(Instant date) {
      this.date = date;
      return this;
    }

    public Builder usersWithAccess(int usersWithAccess) {
      this.usersWithAccess = usersWithAccess;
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

    public Builder numQueries(int numQueries) {
      this.numQueries = numQueries;
      return this;
    }

    public Builder lastUsed(Instant lastUsed) {
      this.lastUsed = lastUsed;
      return this;
    }
  }
}
