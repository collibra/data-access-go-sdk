package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Access controls are measured on two axes: the objects they grant and the users they grant to. An
 * access control can grant objects nobody wants or grant to people who never use it, so the two axes
 * are independent and neither implies the other.
 */
@Generated
public class AccessControlInsightsResult {
  private AccessControlResult accessControl;

  /**
   * Objects axis: how many objects the access control grants, how much of that was used, and the
   * complement of that as a share and a count.
   */
  private int access;

  private Double usage;

  private Double idleShare;

  private int idleCount;

  /**
   * Users axis: the users the access control grants to, how many of them used something through
   * it, that as a share of the granted users, and the ones who never did.
   */
  private int exposedUsers;

  private int activeUserCount;

  private Double activeUsers;

  private int idleUsers;

  /**
   * Queries that ran through this grant in the window.
   */
  private int numQueries;

  public AccessControlInsightsResult() {
  }

  public AccessControlInsightsResult(AccessControlResult accessControl, int access, Double usage,
      Double idleShare, int idleCount, int exposedUsers, int activeUserCount, Double activeUsers,
      int idleUsers, int numQueries) {
    this.accessControl = accessControl;
    this.access = access;
    this.usage = usage;
    this.idleShare = idleShare;
    this.idleCount = idleCount;
    this.exposedUsers = exposedUsers;
    this.activeUserCount = activeUserCount;
    this.activeUsers = activeUsers;
    this.idleUsers = idleUsers;
    this.numQueries = numQueries;
  }

  public AccessControlResult getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControlResult accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * Objects axis: how many objects the access control grants, how much of that was used, and the
   * complement of that as a share and a count.
   */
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

  /**
   * Users axis: the users the access control grants to, how many of them used something through
   * it, that as a share of the granted users, and the ones who never did.
   */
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

  /**
   * Queries that ran through this grant in the window.
   */
  public int getNumQueries() {
    return numQueries;
  }

  public void setNumQueries(int numQueries) {
    this.numQueries = numQueries;
  }

  @Override
  public String toString() {
    return "AccessControlInsightsResult{accessControl='" + accessControl + "', access='" + access + "', usage='" + usage + "', idleShare='" + idleShare + "', idleCount='" + idleCount + "', exposedUsers='" + exposedUsers + "', activeUserCount='" + activeUserCount + "', activeUsers='" + activeUsers + "', idleUsers='" + idleUsers + "', numQueries='" + numQueries + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlInsightsResult that = (AccessControlInsightsResult) o;
    return Objects.equals(accessControl, that.accessControl) &&
        access == that.access &&
        Objects.equals(usage, that.usage) &&
        Objects.equals(idleShare, that.idleShare) &&
        idleCount == that.idleCount &&
        exposedUsers == that.exposedUsers &&
        activeUserCount == that.activeUserCount &&
        Objects.equals(activeUsers, that.activeUsers) &&
        idleUsers == that.idleUsers &&
        numQueries == that.numQueries;
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, access, usage, idleShare, idleCount, exposedUsers, activeUserCount, activeUsers, idleUsers, numQueries);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControlResult accessControl;

    /**
     * Objects axis: how many objects the access control grants, how much of that was used, and the
     * complement of that as a share and a count.
     */
    private int access;

    private Double usage;

    private Double idleShare;

    private int idleCount;

    /**
     * Users axis: the users the access control grants to, how many of them used something through
     * it, that as a share of the granted users, and the ones who never did.
     */
    private int exposedUsers;

    private int activeUserCount;

    private Double activeUsers;

    private int idleUsers;

    /**
     * Queries that ran through this grant in the window.
     */
    private int numQueries;

    public AccessControlInsightsResult build() {
      AccessControlInsightsResult result = new AccessControlInsightsResult();
      result.accessControl = this.accessControl;
      result.access = this.access;
      result.usage = this.usage;
      result.idleShare = this.idleShare;
      result.idleCount = this.idleCount;
      result.exposedUsers = this.exposedUsers;
      result.activeUserCount = this.activeUserCount;
      result.activeUsers = this.activeUsers;
      result.idleUsers = this.idleUsers;
      result.numQueries = this.numQueries;
      return result;
    }

    public Builder accessControl(AccessControlResult accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * Objects axis: how many objects the access control grants, how much of that was used, and the
     * complement of that as a share and a count.
     */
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

    /**
     * Users axis: the users the access control grants to, how many of them used something through
     * it, that as a share of the granted users, and the ones who never did.
     */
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

    /**
     * Queries that ran through this grant in the window.
     */
    public Builder numQueries(int numQueries) {
      this.numQueries = numQueries;
      return this;
    }
  }
}
