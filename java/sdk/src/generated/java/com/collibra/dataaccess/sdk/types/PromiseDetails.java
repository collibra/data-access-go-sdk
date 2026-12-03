package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class PromiseDetails implements PromiseDetailsResult {
  private AccessControl accessControl;

  private Long maxPromiseDuration;

  private Instant promiseExpiresAt;

  private boolean hasGrant;

  private Instant grantExpiresAt;

  public PromiseDetails() {
  }

  public PromiseDetails(AccessControl accessControl, Long maxPromiseDuration,
      Instant promiseExpiresAt, boolean hasGrant, Instant grantExpiresAt) {
    this.accessControl = accessControl;
    this.maxPromiseDuration = maxPromiseDuration;
    this.promiseExpiresAt = promiseExpiresAt;
    this.hasGrant = hasGrant;
    this.grantExpiresAt = grantExpiresAt;
  }

  public AccessControl getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControl accessControl) {
    this.accessControl = accessControl;
  }

  public Long getMaxPromiseDuration() {
    return maxPromiseDuration;
  }

  public void setMaxPromiseDuration(Long maxPromiseDuration) {
    this.maxPromiseDuration = maxPromiseDuration;
  }

  public Instant getPromiseExpiresAt() {
    return promiseExpiresAt;
  }

  public void setPromiseExpiresAt(Instant promiseExpiresAt) {
    this.promiseExpiresAt = promiseExpiresAt;
  }

  public boolean getHasGrant() {
    return hasGrant;
  }

  public void setHasGrant(boolean hasGrant) {
    this.hasGrant = hasGrant;
  }

  public Instant getGrantExpiresAt() {
    return grantExpiresAt;
  }

  public void setGrantExpiresAt(Instant grantExpiresAt) {
    this.grantExpiresAt = grantExpiresAt;
  }

  @Override
  public String toString() {
    return "PromiseDetails{accessControl='" + accessControl + "', maxPromiseDuration='" + maxPromiseDuration + "', promiseExpiresAt='" + promiseExpiresAt + "', hasGrant='" + hasGrant + "', grantExpiresAt='" + grantExpiresAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PromiseDetails that = (PromiseDetails) o;
    return Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(maxPromiseDuration, that.maxPromiseDuration) &&
        Objects.equals(promiseExpiresAt, that.promiseExpiresAt) &&
        hasGrant == that.hasGrant &&
        Objects.equals(grantExpiresAt, that.grantExpiresAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, maxPromiseDuration, promiseExpiresAt, hasGrant, grantExpiresAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControl accessControl;

    private Long maxPromiseDuration;

    private Instant promiseExpiresAt;

    private boolean hasGrant;

    private Instant grantExpiresAt;

    public PromiseDetails build() {
      PromiseDetails result = new PromiseDetails();
      result.accessControl = this.accessControl;
      result.maxPromiseDuration = this.maxPromiseDuration;
      result.promiseExpiresAt = this.promiseExpiresAt;
      result.hasGrant = this.hasGrant;
      result.grantExpiresAt = this.grantExpiresAt;
      return result;
    }

    public Builder accessControl(AccessControl accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    public Builder maxPromiseDuration(Long maxPromiseDuration) {
      this.maxPromiseDuration = maxPromiseDuration;
      return this;
    }

    public Builder promiseExpiresAt(Instant promiseExpiresAt) {
      this.promiseExpiresAt = promiseExpiresAt;
      return this;
    }

    public Builder hasGrant(boolean hasGrant) {
      this.hasGrant = hasGrant;
      return this;
    }

    public Builder grantExpiresAt(Instant grantExpiresAt) {
      this.grantExpiresAt = grantExpiresAt;
      return this;
    }
  }
}
