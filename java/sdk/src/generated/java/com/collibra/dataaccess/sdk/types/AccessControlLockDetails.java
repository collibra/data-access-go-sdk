package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the details about locks on parts of an access control.
 */
@Generated
public class AccessControlLockDetails {
  /**
   * The reason explaining why this is locked.
   */
  private String reason;

  /**
   * The type of lock.
   */
  private AccessControlLockType lockType;

  public AccessControlLockDetails() {
  }

  public AccessControlLockDetails(String reason, AccessControlLockType lockType) {
    this.reason = reason;
    this.lockType = lockType;
  }

  /**
   * The reason explaining why this is locked.
   */
  public String getReason() {
    return reason;
  }

  public void setReason(String reason) {
    this.reason = reason;
  }

  /**
   * The type of lock.
   */
  public AccessControlLockType getLockType() {
    return lockType;
  }

  public void setLockType(AccessControlLockType lockType) {
    this.lockType = lockType;
  }

  @Override
  public String toString() {
    return "AccessControlLockDetails{reason='" + reason + "', lockType='" + lockType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlLockDetails that = (AccessControlLockDetails) o;
    return Objects.equals(reason, that.reason) &&
        Objects.equals(lockType, that.lockType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(reason, lockType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The reason explaining why this is locked.
     */
    private String reason;

    /**
     * The type of lock.
     */
    private AccessControlLockType lockType;

    public AccessControlLockDetails build() {
      AccessControlLockDetails result = new AccessControlLockDetails();
      result.reason = this.reason;
      result.lockType = this.lockType;
      return result;
    }

    /**
     * The reason explaining why this is locked.
     */
    public Builder reason(String reason) {
      this.reason = reason;
      return this;
    }

    /**
     * The type of lock.
     */
    public Builder lockType(AccessControlLockType lockType) {
      this.lockType = lockType;
      return this;
    }
  }
}
