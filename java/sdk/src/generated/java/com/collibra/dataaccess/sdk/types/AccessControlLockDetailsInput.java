package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input for defining the lock details.
 */
@Generated
public class AccessControlLockDetailsInput {
  /**
   * The reason for locking this part of the access control.
   */
  private String reason;

  /**
   * The lock type.
   */
  private AccessControlLockType lockType = AccessControlLockType.UserOnly;

  public AccessControlLockDetailsInput() {
  }

  public AccessControlLockDetailsInput(String reason, AccessControlLockType lockType) {
    this.reason = reason;
    this.lockType = lockType;
  }

  /**
   * The reason for locking this part of the access control.
   */
  public String getReason() {
    return reason;
  }

  public void setReason(String reason) {
    this.reason = reason;
  }

  /**
   * The lock type.
   */
  public AccessControlLockType getLockType() {
    return lockType;
  }

  public void setLockType(AccessControlLockType lockType) {
    this.lockType = lockType;
  }

  @Override
  public String toString() {
    return "AccessControlLockDetailsInput{reason='" + reason + "', lockType='" + lockType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlLockDetailsInput that = (AccessControlLockDetailsInput) o;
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
     * The reason for locking this part of the access control.
     */
    private String reason;

    /**
     * The lock type.
     */
    private AccessControlLockType lockType = AccessControlLockType.UserOnly;

    public AccessControlLockDetailsInput build() {
      AccessControlLockDetailsInput result = new AccessControlLockDetailsInput();
      result.reason = this.reason;
      result.lockType = this.lockType;
      return result;
    }

    /**
     * The reason for locking this part of the access control.
     */
    public Builder reason(String reason) {
      this.reason = reason;
      return this;
    }

    /**
     * The lock type.
     */
    public Builder lockType(AccessControlLockType lockType) {
      this.lockType = lockType;
      return this;
    }
  }
}
