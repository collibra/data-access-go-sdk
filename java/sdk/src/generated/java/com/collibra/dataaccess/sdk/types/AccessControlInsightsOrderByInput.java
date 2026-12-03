package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlInsightsOrderByInput {
  private Sort accessControl;

  private Sort access;

  private Sort usage;

  private Sort exposedUsers;

  private Sort activeUserCount;

  private Sort activeUsers;

  private Sort idleUsers;

  private Sort idleShare;

  private Sort idleCount;

  private Sort numQueries;

  public AccessControlInsightsOrderByInput() {
  }

  public AccessControlInsightsOrderByInput(Sort accessControl, Sort access, Sort usage,
      Sort exposedUsers, Sort activeUserCount, Sort activeUsers, Sort idleUsers, Sort idleShare,
      Sort idleCount, Sort numQueries) {
    this.accessControl = accessControl;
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

  public Sort getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(Sort accessControl) {
    this.accessControl = accessControl;
  }

  public Sort getAccess() {
    return access;
  }

  public void setAccess(Sort access) {
    this.access = access;
  }

  public Sort getUsage() {
    return usage;
  }

  public void setUsage(Sort usage) {
    this.usage = usage;
  }

  public Sort getExposedUsers() {
    return exposedUsers;
  }

  public void setExposedUsers(Sort exposedUsers) {
    this.exposedUsers = exposedUsers;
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

  public Sort getIdleUsers() {
    return idleUsers;
  }

  public void setIdleUsers(Sort idleUsers) {
    this.idleUsers = idleUsers;
  }

  public Sort getIdleShare() {
    return idleShare;
  }

  public void setIdleShare(Sort idleShare) {
    this.idleShare = idleShare;
  }

  public Sort getIdleCount() {
    return idleCount;
  }

  public void setIdleCount(Sort idleCount) {
    this.idleCount = idleCount;
  }

  public Sort getNumQueries() {
    return numQueries;
  }

  public void setNumQueries(Sort numQueries) {
    this.numQueries = numQueries;
  }

  @Override
  public String toString() {
    return "AccessControlInsightsOrderByInput{accessControl='" + accessControl + "', access='" + access + "', usage='" + usage + "', exposedUsers='" + exposedUsers + "', activeUserCount='" + activeUserCount + "', activeUsers='" + activeUsers + "', idleUsers='" + idleUsers + "', idleShare='" + idleShare + "', idleCount='" + idleCount + "', numQueries='" + numQueries + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlInsightsOrderByInput that = (AccessControlInsightsOrderByInput) o;
    return Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(access, that.access) &&
        Objects.equals(usage, that.usage) &&
        Objects.equals(exposedUsers, that.exposedUsers) &&
        Objects.equals(activeUserCount, that.activeUserCount) &&
        Objects.equals(activeUsers, that.activeUsers) &&
        Objects.equals(idleUsers, that.idleUsers) &&
        Objects.equals(idleShare, that.idleShare) &&
        Objects.equals(idleCount, that.idleCount) &&
        Objects.equals(numQueries, that.numQueries);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, access, usage, exposedUsers, activeUserCount, activeUsers, idleUsers, idleShare, idleCount, numQueries);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort accessControl;

    private Sort access;

    private Sort usage;

    private Sort exposedUsers;

    private Sort activeUserCount;

    private Sort activeUsers;

    private Sort idleUsers;

    private Sort idleShare;

    private Sort idleCount;

    private Sort numQueries;

    public AccessControlInsightsOrderByInput build() {
      AccessControlInsightsOrderByInput result = new AccessControlInsightsOrderByInput();
      result.accessControl = this.accessControl;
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

    public Builder accessControl(Sort accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    public Builder access(Sort access) {
      this.access = access;
      return this;
    }

    public Builder usage(Sort usage) {
      this.usage = usage;
      return this;
    }

    public Builder exposedUsers(Sort exposedUsers) {
      this.exposedUsers = exposedUsers;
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

    public Builder idleUsers(Sort idleUsers) {
      this.idleUsers = idleUsers;
      return this;
    }

    public Builder idleShare(Sort idleShare) {
      this.idleShare = idleShare;
      return this;
    }

    public Builder idleCount(Sort idleCount) {
      this.idleCount = idleCount;
      return this;
    }

    public Builder numQueries(Sort numQueries) {
      this.numQueries = numQueries;
      return this;
    }
  }
}
