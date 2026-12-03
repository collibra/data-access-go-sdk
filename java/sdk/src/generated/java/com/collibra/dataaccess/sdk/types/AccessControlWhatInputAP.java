package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Input object to represent an access control WHAT item for the access control.
 */
@Generated
public class AccessControlWhatInputAP {
  /**
   * The ID of the access control to add in the WHAT of the access control.
   */
  private String accessControl;

  private Instant expiresAt;

  public AccessControlWhatInputAP() {
  }

  public AccessControlWhatInputAP(String accessControl, Instant expiresAt) {
    this.accessControl = accessControl;
    this.expiresAt = expiresAt;
  }

  /**
   * The ID of the access control to add in the WHAT of the access control.
   */
  public String getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(String accessControl) {
    this.accessControl = accessControl;
  }

  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  @Override
  public String toString() {
    return "AccessControlWhatInputAP{accessControl='" + accessControl + "', expiresAt='" + expiresAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhatInputAP that = (AccessControlWhatInputAP) o;
    return Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(expiresAt, that.expiresAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, expiresAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the access control to add in the WHAT of the access control.
     */
    private String accessControl;

    private Instant expiresAt;

    public AccessControlWhatInputAP build() {
      AccessControlWhatInputAP result = new AccessControlWhatInputAP();
      result.accessControl = this.accessControl;
      result.expiresAt = this.expiresAt;
      return result;
    }

    /**
     * The ID of the access control to add in the WHAT of the access control.
     */
    public Builder accessControl(String accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }
  }
}
