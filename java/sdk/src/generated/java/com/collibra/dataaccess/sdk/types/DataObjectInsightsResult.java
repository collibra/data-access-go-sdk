package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Counts are absolute numbers rather than shares of the whole population: a share of every user or
 * every object collapses towards zero as a tenant grows, while the count itself stays meaningful.
 * Ratios are only used where the numerator is a subset of the denominator, and they are nullable
 * because a zero denominator is "not applicable", not "zero percent".
 *
 * An object is reported only on its active side. The idle complement is reported on the user and
 * access-control screens, where the holder of the unexercised access is the subject of the row.
 */
@Generated
public class DataObjectInsightsResult {
  private DataObject dataObject;

  /**
   * Users who can access this object, whether or not they ever touched it.
   */
  private int usersWithAccess;

  /**
   * Users who queried this object in the window and can access it.
   */
  private int activeUserCount;

  /**
   * activeUserCount over usersWithAccess.
   */
  private Double activeUsers;

  /**
   * Queries against this object in the window, counted only for users with a live grant.
   */
  private int numQueries;

  /**
   * The most recent such query.
   */
  private Instant lastUsed;

  public DataObjectInsightsResult() {
  }

  public DataObjectInsightsResult(DataObject dataObject, int usersWithAccess, int activeUserCount,
      Double activeUsers, int numQueries, Instant lastUsed) {
    this.dataObject = dataObject;
    this.usersWithAccess = usersWithAccess;
    this.activeUserCount = activeUserCount;
    this.activeUsers = activeUsers;
    this.numQueries = numQueries;
    this.lastUsed = lastUsed;
  }

  public DataObject getDataObject() {
    return dataObject;
  }

  public void setDataObject(DataObject dataObject) {
    this.dataObject = dataObject;
  }

  /**
   * Users who can access this object, whether or not they ever touched it.
   */
  public int getUsersWithAccess() {
    return usersWithAccess;
  }

  public void setUsersWithAccess(int usersWithAccess) {
    this.usersWithAccess = usersWithAccess;
  }

  /**
   * Users who queried this object in the window and can access it.
   */
  public int getActiveUserCount() {
    return activeUserCount;
  }

  public void setActiveUserCount(int activeUserCount) {
    this.activeUserCount = activeUserCount;
  }

  /**
   * activeUserCount over usersWithAccess.
   */
  public Double getActiveUsers() {
    return activeUsers;
  }

  public void setActiveUsers(Double activeUsers) {
    this.activeUsers = activeUsers;
  }

  /**
   * Queries against this object in the window, counted only for users with a live grant.
   */
  public int getNumQueries() {
    return numQueries;
  }

  public void setNumQueries(int numQueries) {
    this.numQueries = numQueries;
  }

  /**
   * The most recent such query.
   */
  public Instant getLastUsed() {
    return lastUsed;
  }

  public void setLastUsed(Instant lastUsed) {
    this.lastUsed = lastUsed;
  }

  @Override
  public String toString() {
    return "DataObjectInsightsResult{dataObject='" + dataObject + "', usersWithAccess='" + usersWithAccess + "', activeUserCount='" + activeUserCount + "', activeUsers='" + activeUsers + "', numQueries='" + numQueries + "', lastUsed='" + lastUsed + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectInsightsResult that = (DataObjectInsightsResult) o;
    return Objects.equals(dataObject, that.dataObject) &&
        usersWithAccess == that.usersWithAccess &&
        activeUserCount == that.activeUserCount &&
        Objects.equals(activeUsers, that.activeUsers) &&
        numQueries == that.numQueries &&
        Objects.equals(lastUsed, that.lastUsed);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject, usersWithAccess, activeUserCount, activeUsers, numQueries, lastUsed);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private DataObject dataObject;

    /**
     * Users who can access this object, whether or not they ever touched it.
     */
    private int usersWithAccess;

    /**
     * Users who queried this object in the window and can access it.
     */
    private int activeUserCount;

    /**
     * activeUserCount over usersWithAccess.
     */
    private Double activeUsers;

    /**
     * Queries against this object in the window, counted only for users with a live grant.
     */
    private int numQueries;

    /**
     * The most recent such query.
     */
    private Instant lastUsed;

    public DataObjectInsightsResult build() {
      DataObjectInsightsResult result = new DataObjectInsightsResult();
      result.dataObject = this.dataObject;
      result.usersWithAccess = this.usersWithAccess;
      result.activeUserCount = this.activeUserCount;
      result.activeUsers = this.activeUsers;
      result.numQueries = this.numQueries;
      result.lastUsed = this.lastUsed;
      return result;
    }

    public Builder dataObject(DataObject dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    /**
     * Users who can access this object, whether or not they ever touched it.
     */
    public Builder usersWithAccess(int usersWithAccess) {
      this.usersWithAccess = usersWithAccess;
      return this;
    }

    /**
     * Users who queried this object in the window and can access it.
     */
    public Builder activeUserCount(int activeUserCount) {
      this.activeUserCount = activeUserCount;
      return this;
    }

    /**
     * activeUserCount over usersWithAccess.
     */
    public Builder activeUsers(Double activeUsers) {
      this.activeUsers = activeUsers;
      return this;
    }

    /**
     * Queries against this object in the window, counted only for users with a live grant.
     */
    public Builder numQueries(int numQueries) {
      this.numQueries = numQueries;
      return this;
    }

    /**
     * The most recent such query.
     */
    public Builder lastUsed(Instant lastUsed) {
      this.lastUsed = lastUsed;
      return this;
    }
  }
}
