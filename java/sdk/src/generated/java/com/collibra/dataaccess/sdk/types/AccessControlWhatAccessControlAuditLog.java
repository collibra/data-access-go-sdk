package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the change to a WHAT access control item in the access control.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlWhatAccessControlAuditLog implements AuditDiffItem {
  /**
   * The ID of the access control of the WHAT item.
   */
  private String accessControlId;

  /**
   * The access control of the WHAT item.
   */
  private AccessControlResult accessControl;

  /**
   * The latest (non-deleted) version of the WHAT access control item.
   */
  private AccessControlRevision lastRevisionItem;

  /**
   * The change to the expiration date of the WHAT item.
   */
  private ModifiedTime expiresAt;

  private AccessWhoItemType type;

  private ModifiedDuration promiseDuration;

  public AccessControlWhatAccessControlAuditLog() {
  }

  public AccessControlWhatAccessControlAuditLog(String accessControlId,
      AccessControlResult accessControl, AccessControlRevision lastRevisionItem,
      ModifiedTime expiresAt, AccessWhoItemType type, ModifiedDuration promiseDuration) {
    this.accessControlId = accessControlId;
    this.accessControl = accessControl;
    this.lastRevisionItem = lastRevisionItem;
    this.expiresAt = expiresAt;
    this.type = type;
    this.promiseDuration = promiseDuration;
  }

  /**
   * The ID of the access control of the WHAT item.
   */
  public String getAccessControlId() {
    return accessControlId;
  }

  public void setAccessControlId(String accessControlId) {
    this.accessControlId = accessControlId;
  }

  /**
   * The access control of the WHAT item.
   */
  public AccessControlResult getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControlResult accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The latest (non-deleted) version of the WHAT access control item.
   */
  public AccessControlRevision getLastRevisionItem() {
    return lastRevisionItem;
  }

  public void setLastRevisionItem(AccessControlRevision lastRevisionItem) {
    this.lastRevisionItem = lastRevisionItem;
  }

  /**
   * The change to the expiration date of the WHAT item.
   */
  public ModifiedTime getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(ModifiedTime expiresAt) {
    this.expiresAt = expiresAt;
  }

  public AccessWhoItemType getType() {
    return type;
  }

  public void setType(AccessWhoItemType type) {
    this.type = type;
  }

  public ModifiedDuration getPromiseDuration() {
    return promiseDuration;
  }

  public void setPromiseDuration(ModifiedDuration promiseDuration) {
    this.promiseDuration = promiseDuration;
  }

  @Override
  public String toString() {
    return "AccessControlWhatAccessControlAuditLog{accessControlId='" + accessControlId + "', accessControl='" + accessControl + "', lastRevisionItem='" + lastRevisionItem + "', expiresAt='" + expiresAt + "', type='" + type + "', promiseDuration='" + promiseDuration + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhatAccessControlAuditLog that = (AccessControlWhatAccessControlAuditLog) o;
    return Objects.equals(accessControlId, that.accessControlId) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(lastRevisionItem, that.lastRevisionItem) &&
        Objects.equals(expiresAt, that.expiresAt) &&
        Objects.equals(type, that.type) &&
        Objects.equals(promiseDuration, that.promiseDuration);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlId, accessControl, lastRevisionItem, expiresAt, type, promiseDuration);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the access control of the WHAT item.
     */
    private String accessControlId;

    /**
     * The access control of the WHAT item.
     */
    private AccessControlResult accessControl;

    /**
     * The latest (non-deleted) version of the WHAT access control item.
     */
    private AccessControlRevision lastRevisionItem;

    /**
     * The change to the expiration date of the WHAT item.
     */
    private ModifiedTime expiresAt;

    private AccessWhoItemType type;

    private ModifiedDuration promiseDuration;

    public AccessControlWhatAccessControlAuditLog build() {
      AccessControlWhatAccessControlAuditLog result = new AccessControlWhatAccessControlAuditLog();
      result.accessControlId = this.accessControlId;
      result.accessControl = this.accessControl;
      result.lastRevisionItem = this.lastRevisionItem;
      result.expiresAt = this.expiresAt;
      result.type = this.type;
      result.promiseDuration = this.promiseDuration;
      return result;
    }

    /**
     * The ID of the access control of the WHAT item.
     */
    public Builder accessControlId(String accessControlId) {
      this.accessControlId = accessControlId;
      return this;
    }

    /**
     * The access control of the WHAT item.
     */
    public Builder accessControl(AccessControlResult accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The latest (non-deleted) version of the WHAT access control item.
     */
    public Builder lastRevisionItem(AccessControlRevision lastRevisionItem) {
      this.lastRevisionItem = lastRevisionItem;
      return this;
    }

    /**
     * The change to the expiration date of the WHAT item.
     */
    public Builder expiresAt(ModifiedTime expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }

    public Builder type(AccessWhoItemType type) {
      this.type = type;
      return this;
    }

    public Builder promiseDuration(ModifiedDuration promiseDuration) {
      this.promiseDuration = promiseDuration;
      return this;
    }
  }
}
