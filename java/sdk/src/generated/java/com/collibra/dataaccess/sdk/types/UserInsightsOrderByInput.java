package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class UserInsightsOrderByInput {
  private Sort user;

  private Sort access;

  private Sort usage;

  private Sort idleShare;

  private Sort idleCount;

  private Sort numQueries;

  public UserInsightsOrderByInput() {
  }

  public UserInsightsOrderByInput(Sort user, Sort access, Sort usage, Sort idleShare,
      Sort idleCount, Sort numQueries) {
    this.user = user;
    this.access = access;
    this.usage = usage;
    this.idleShare = idleShare;
    this.idleCount = idleCount;
    this.numQueries = numQueries;
  }

  public Sort getUser() {
    return user;
  }

  public void setUser(Sort user) {
    this.user = user;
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
    return "UserInsightsOrderByInput{user='" + user + "', access='" + access + "', usage='" + usage + "', idleShare='" + idleShare + "', idleCount='" + idleCount + "', numQueries='" + numQueries + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserInsightsOrderByInput that = (UserInsightsOrderByInput) o;
    return Objects.equals(user, that.user) &&
        Objects.equals(access, that.access) &&
        Objects.equals(usage, that.usage) &&
        Objects.equals(idleShare, that.idleShare) &&
        Objects.equals(idleCount, that.idleCount) &&
        Objects.equals(numQueries, that.numQueries);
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
    private Sort user;

    private Sort access;

    private Sort usage;

    private Sort idleShare;

    private Sort idleCount;

    private Sort numQueries;

    public UserInsightsOrderByInput build() {
      UserInsightsOrderByInput result = new UserInsightsOrderByInput();
      result.user = this.user;
      result.access = this.access;
      result.usage = this.usage;
      result.idleShare = this.idleShare;
      result.idleCount = this.idleCount;
      result.numQueries = this.numQueries;
      return result;
    }

    public Builder user(Sort user) {
      this.user = user;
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
