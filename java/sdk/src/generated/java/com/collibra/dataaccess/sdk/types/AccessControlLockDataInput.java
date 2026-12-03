package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input for defining the lock settings
 */
@Generated
public class AccessControlLockDataInput {
  /**
   * The part of the access control to lock.
   */
  private AccessControlLock lockKey;

  /**
   * The lock details.
   */
  private AccessControlLockDetailsInput details = new AccessControlLockDetailsInput(){{setLockType(AccessControlLockType.UserOnly);}};

  public AccessControlLockDataInput() {
  }

  public AccessControlLockDataInput(AccessControlLock lockKey,
      AccessControlLockDetailsInput details) {
    this.lockKey = lockKey;
    this.details = details;
  }

  /**
   * The part of the access control to lock.
   */
  public AccessControlLock getLockKey() {
    return lockKey;
  }

  public void setLockKey(AccessControlLock lockKey) {
    this.lockKey = lockKey;
  }

  /**
   * The lock details.
   */
  public AccessControlLockDetailsInput getDetails() {
    return details;
  }

  public void setDetails(AccessControlLockDetailsInput details) {
    this.details = details;
  }

  @Override
  public String toString() {
    return "AccessControlLockDataInput{lockKey='" + lockKey + "', details='" + details + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlLockDataInput that = (AccessControlLockDataInput) o;
    return Objects.equals(lockKey, that.lockKey) &&
        Objects.equals(details, that.details);
  }

  @Override
  public int hashCode() {
    return Objects.hash(lockKey, details);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The part of the access control to lock.
     */
    private AccessControlLock lockKey;

    /**
     * The lock details.
     */
    private AccessControlLockDetailsInput details = new AccessControlLockDetailsInput(){{setLockType(AccessControlLockType.UserOnly);}};

    public AccessControlLockDataInput build() {
      AccessControlLockDataInput result = new AccessControlLockDataInput();
      result.lockKey = this.lockKey;
      result.details = this.details;
      return result;
    }

    /**
     * The part of the access control to lock.
     */
    public Builder lockKey(AccessControlLock lockKey) {
      this.lockKey = lockKey;
      return this;
    }

    /**
     * The lock details.
     */
    public Builder details(AccessControlLockDetailsInput details) {
      this.details = details;
      return this;
    }
  }
}
