package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a lock on an access control field.
 */
@Generated
public class AccessControlLockData {
  /**
   * The part that is locked.
   */
  private AccessControlLock lockKey;

  /**
   * Details about the locking.
   */
  private AccessControlLockDetails details;

  public AccessControlLockData() {
  }

  public AccessControlLockData(AccessControlLock lockKey, AccessControlLockDetails details) {
    this.lockKey = lockKey;
    this.details = details;
  }

  /**
   * The part that is locked.
   */
  public AccessControlLock getLockKey() {
    return lockKey;
  }

  public void setLockKey(AccessControlLock lockKey) {
    this.lockKey = lockKey;
  }

  /**
   * Details about the locking.
   */
  public AccessControlLockDetails getDetails() {
    return details;
  }

  public void setDetails(AccessControlLockDetails details) {
    this.details = details;
  }

  @Override
  public String toString() {
    return "AccessControlLockData{lockKey='" + lockKey + "', details='" + details + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlLockData that = (AccessControlLockData) o;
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
     * The part that is locked.
     */
    private AccessControlLock lockKey;

    /**
     * Details about the locking.
     */
    private AccessControlLockDetails details;

    public AccessControlLockData build() {
      AccessControlLockData result = new AccessControlLockData();
      result.lockKey = this.lockKey;
      result.details = this.details;
      return result;
    }

    /**
     * The part that is locked.
     */
    public Builder lockKey(AccessControlLock lockKey) {
      this.lockKey = lockKey;
      return this;
    }

    /**
     * Details about the locking.
     */
    public Builder details(AccessControlLockDetails details) {
      this.details = details;
      return this;
    }
  }
}
