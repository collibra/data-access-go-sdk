package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DataObjectInsightsOrderByInput {
  private Sort dataObject;

  private Sort usersWithAccess;

  private Sort activeUserCount;

  private Sort activeUsers;

  private Sort numQueries;

  private Sort lastUsed;

  public DataObjectInsightsOrderByInput() {
  }

  public DataObjectInsightsOrderByInput(Sort dataObject, Sort usersWithAccess, Sort activeUserCount,
      Sort activeUsers, Sort numQueries, Sort lastUsed) {
    this.dataObject = dataObject;
    this.usersWithAccess = usersWithAccess;
    this.activeUserCount = activeUserCount;
    this.activeUsers = activeUsers;
    this.numQueries = numQueries;
    this.lastUsed = lastUsed;
  }

  public Sort getDataObject() {
    return dataObject;
  }

  public void setDataObject(Sort dataObject) {
    this.dataObject = dataObject;
  }

  public Sort getUsersWithAccess() {
    return usersWithAccess;
  }

  public void setUsersWithAccess(Sort usersWithAccess) {
    this.usersWithAccess = usersWithAccess;
  }

  public Sort getActiveUserCount() {
    return activeUserCount;
  }

  public void setActiveUserCount(Sort activeUserCount) {
    this.activeUserCount = activeUserCount;
  }

  public Sort getActiveUsers() {
    return activeUsers;
  }

  public void setActiveUsers(Sort activeUsers) {
    this.activeUsers = activeUsers;
  }

  public Sort getNumQueries() {
    return numQueries;
  }

  public void setNumQueries(Sort numQueries) {
    this.numQueries = numQueries;
  }

  public Sort getLastUsed() {
    return lastUsed;
  }

  public void setLastUsed(Sort lastUsed) {
    this.lastUsed = lastUsed;
  }

  @Override
  public String toString() {
    return "DataObjectInsightsOrderByInput{dataObject='" + dataObject + "', usersWithAccess='" + usersWithAccess + "', activeUserCount='" + activeUserCount + "', activeUsers='" + activeUsers + "', numQueries='" + numQueries + "', lastUsed='" + lastUsed + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectInsightsOrderByInput that = (DataObjectInsightsOrderByInput) o;
    return Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(usersWithAccess, that.usersWithAccess) &&
        Objects.equals(activeUserCount, that.activeUserCount) &&
        Objects.equals(activeUsers, that.activeUsers) &&
        Objects.equals(numQueries, that.numQueries) &&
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
    private Sort dataObject;

    private Sort usersWithAccess;

    private Sort activeUserCount;

    private Sort activeUsers;

    private Sort numQueries;

    private Sort lastUsed;

    public DataObjectInsightsOrderByInput build() {
      DataObjectInsightsOrderByInput result = new DataObjectInsightsOrderByInput();
      result.dataObject = this.dataObject;
      result.usersWithAccess = this.usersWithAccess;
      result.activeUserCount = this.activeUserCount;
      result.activeUsers = this.activeUsers;
      result.numQueries = this.numQueries;
      result.lastUsed = this.lastUsed;
      return result;
    }

    public Builder dataObject(Sort dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    public Builder usersWithAccess(Sort usersWithAccess) {
      this.usersWithAccess = usersWithAccess;
      return this;
    }

    public Builder activeUserCount(Sort activeUserCount) {
      this.activeUserCount = activeUserCount;
      return this;
    }

    public Builder activeUsers(Sort activeUsers) {
      this.activeUsers = activeUsers;
      return this;
    }

    public Builder numQueries(Sort numQueries) {
      this.numQueries = numQueries;
      return this;
    }

    public Builder lastUsed(Sort lastUsed) {
      this.lastUsed = lastUsed;
      return this;
    }
  }
}
