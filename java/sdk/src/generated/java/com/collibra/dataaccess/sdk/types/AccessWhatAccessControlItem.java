package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents the access control item in the WHAT list of an access control.
 */
@Generated
public class AccessWhatAccessControlItem {
  /**
   * The access control that is part of the WHAT items of this access control.
   */
  private AccessControl accessControl;

  /**
   * The optional expiration time for this WHAT item.
   */
  private Instant expiresAt;

  /**
   * Identifies how the inverse WHO relationship was provisioned. `Internal` covers regular/manually-managed WHO links.
   */
  private AccessWhoSource whoSource;

  public AccessWhatAccessControlItem() {
  }

  public AccessWhatAccessControlItem(AccessControl accessControl, Instant expiresAt,
      AccessWhoSource whoSource) {
    this.accessControl = accessControl;
    this.expiresAt = expiresAt;
    this.whoSource = whoSource;
  }

  /**
   * The access control that is part of the WHAT items of this access control.
   */
  public AccessControl getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControl accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The optional expiration time for this WHAT item.
   */
  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  /**
   * Identifies how the inverse WHO relationship was provisioned. `Internal` covers regular/manually-managed WHO links.
   */
  public AccessWhoSource getWhoSource() {
    return whoSource;
  }

  public void setWhoSource(AccessWhoSource whoSource) {
    this.whoSource = whoSource;
  }

  @Override
  public String toString() {
    return "AccessWhatAccessControlItem{accessControl='" + accessControl + "', expiresAt='" + expiresAt + "', whoSource='" + whoSource + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessWhatAccessControlItem that = (AccessWhatAccessControlItem) o;
    return Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(expiresAt, that.expiresAt) &&
        Objects.equals(whoSource, that.whoSource);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, expiresAt, whoSource);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The access control that is part of the WHAT items of this access control.
     */
    private AccessControl accessControl;

    /**
     * The optional expiration time for this WHAT item.
     */
    private Instant expiresAt;

    /**
     * Identifies how the inverse WHO relationship was provisioned. `Internal` covers regular/manually-managed WHO links.
     */
    private AccessWhoSource whoSource;

    public AccessWhatAccessControlItem build() {
      AccessWhatAccessControlItem result = new AccessWhatAccessControlItem();
      result.accessControl = this.accessControl;
      result.expiresAt = this.expiresAt;
      result.whoSource = this.whoSource;
      return result;
    }

    /**
     * The access control that is part of the WHAT items of this access control.
     */
    public Builder accessControl(AccessControl accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The optional expiration time for this WHAT item.
     */
    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }

    /**
     * Identifies how the inverse WHO relationship was provisioned. `Internal` covers regular/manually-managed WHO links.
     */
    public Builder whoSource(AccessWhoSource whoSource) {
      this.whoSource = whoSource;
      return this;
    }
  }
}
