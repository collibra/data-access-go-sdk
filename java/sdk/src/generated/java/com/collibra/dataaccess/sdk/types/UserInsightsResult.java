package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Double;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class UserInsightsResult {
  private User user;

  /**
   * Distinct objects the user can reach.
   */
  private int access;

  /**
   * The share of those objects the user actually queried in the window.
   */
  private Double usage;

  /**
   * The complement of usage, as a share and as a count of objects never touched. Both are published
   * because they rank differently: the share says how wasteful the access is, the count says how
   * much of it is wasted.
   */
  private Double idleShare;

  private int idleCount;

  /**
   * Statements the user's accounts ran in the window, per the source system. A permission-scoped
   * request instead returns the object-touch sum used elsewhere, since a true count has no such split.
   */
  private int numQueries;

  public UserInsightsResult() {
  }

  public UserInsightsResult(User user, int access, Double usage, Double idleShare, int idleCount,
      int numQueries) {
    this.user = user;
    this.access = access;
    this.usage = usage;
    this.idleShare = idleShare;
    this.idleCount = idleCount;
    this.numQueries = numQueries;
  }

  public User getUser() {
    return user;
  }

  public void setUser(User user) {
    this.user = user;
  }

  /**
   * Distinct objects the user can reach.
   */
  public int getAccess() {
    return access;
  }

  public void setAccess(int access) {
    this.access = access;
  }

  /**
   * The share of those objects the user actually queried in the window.
   */
  public Double getUsage() {
    return usage;
  }

  public void setUsage(Double usage) {
    this.usage = usage;
  }

  /**
   * The complement of usage, as a share and as a count of objects never touched. Both are published
   * because they rank differently: the share says how wasteful the access is, the count says how
   * much of it is wasted.
   */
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
   * Statements the user's accounts ran in the window, per the source system. A permission-scoped
   * request instead returns the object-touch sum used elsewhere, since a true count has no such split.
   */
  public int getNumQueries() {
    return numQueries;
  }

  public void setNumQueries(int numQueries) {
    this.numQueries = numQueries;
  }

  @Override
  public String toString() {
    return "UserInsightsResult{user='" + user + "', access='" + access + "', usage='" + usage + "', idleShare='" + idleShare + "', idleCount='" + idleCount + "', numQueries='" + numQueries + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserInsightsResult that = (UserInsightsResult) o;
    return Objects.equals(user, that.user) &&
        access == that.access &&
        Objects.equals(usage, that.usage) &&
        Objects.equals(idleShare, that.idleShare) &&
        idleCount == that.idleCount &&
        numQueries == that.numQueries;
  }

  @Override
  public int hashCode() {
    return Objects.hash(user, access, usage, idleShare, idleCount, numQueries);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private User user;

    /**
     * Distinct objects the user can reach.
     */
    private int access;

    /**
     * The share of those objects the user actually queried in the window.
     */
    private Double usage;

    /**
     * The complement of usage, as a share and as a count of objects never touched. Both are published
     * because they rank differently: the share says how wasteful the access is, the count says how
     * much of it is wasted.
     */
    private Double idleShare;

    private int idleCount;

    /**
     * Statements the user's accounts ran in the window, per the source system. A permission-scoped
     * request instead returns the object-touch sum used elsewhere, since a true count has no such split.
     */
    private int numQueries;

    public UserInsightsResult build() {
      UserInsightsResult result = new UserInsightsResult();
      result.user = this.user;
      result.access = this.access;
      result.usage = this.usage;
      result.idleShare = this.idleShare;
      result.idleCount = this.idleCount;
      result.numQueries = this.numQueries;
      return result;
    }

    public Builder user(User user) {
      this.user = user;
      return this;
    }

    /**
     * Distinct objects the user can reach.
     */
    public Builder access(int access) {
      this.access = access;
      return this;
    }

    /**
     * The share of those objects the user actually queried in the window.
     */
    public Builder usage(Double usage) {
      this.usage = usage;
      return this;
    }

    /**
     * The complement of usage, as a share and as a count of objects never touched. Both are published
     * because they rank differently: the share says how wasteful the access is, the count says how
     * much of it is wasted.
     */
    public Builder idleShare(Double idleShare) {
      this.idleShare = idleShare;
      return this;
    }

    public Builder idleCount(int idleCount) {
      this.idleCount = idleCount;
      return this;
    }

    /**
     * Statements the user's accounts ran in the window, per the source system. A permission-scoped
     * request instead returns the object-touch sum used elsewhere, since a true count has no such split.
     */
    public Builder numQueries(int numQueries) {
      this.numQueries = numQueries;
      return this;
    }
  }
}
