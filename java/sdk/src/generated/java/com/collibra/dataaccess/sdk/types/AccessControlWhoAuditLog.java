package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the change to a WHO item in the access control.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlWhoAuditLog implements AuditDiffItem {
  /**
   * The ID of the WHO item that was changed.
   */
  private String itemId;

  /**
   * The type of the WHO item.
   */
  private WhoItemAuditLogType itemType;

  /**
   * The WHO item itself.
   */
  private AccessWhoItemItem item;

  /**
   * The latest (non-deleted) version of the who item.
   */
  private AccessControlWhoLastRevisionItem lastRevisionItem;

  /**
   * The change to the expiration date of the WHO item.
   */
  private ModifiedTime expiresAt;

  /**
   * A change to the type of the WHO item (grant or promise).
   */
  private AccessWhoItemType type;

  /**
   * A change to the promise duration.
   */
  private ModifiedDuration promiseDuration;

  public AccessControlWhoAuditLog() {
  }

  public AccessControlWhoAuditLog(String itemId, WhoItemAuditLogType itemType,
      AccessWhoItemItem item, AccessControlWhoLastRevisionItem lastRevisionItem,
      ModifiedTime expiresAt, AccessWhoItemType type, ModifiedDuration promiseDuration) {
    this.itemId = itemId;
    this.itemType = itemType;
    this.item = item;
    this.lastRevisionItem = lastRevisionItem;
    this.expiresAt = expiresAt;
    this.type = type;
    this.promiseDuration = promiseDuration;
  }

  /**
   * The ID of the WHO item that was changed.
   */
  public String getItemId() {
    return itemId;
  }

  public void setItemId(String itemId) {
    this.itemId = itemId;
  }

  /**
   * The type of the WHO item.
   */
  public WhoItemAuditLogType getItemType() {
    return itemType;
  }

  public void setItemType(WhoItemAuditLogType itemType) {
    this.itemType = itemType;
  }

  /**
   * The WHO item itself.
   */
  public AccessWhoItemItem getItem() {
    return item;
  }

  public void setItem(AccessWhoItemItem item) {
    this.item = item;
  }

  /**
   * The latest (non-deleted) version of the who item.
   */
  public AccessControlWhoLastRevisionItem getLastRevisionItem() {
    return lastRevisionItem;
  }

  public void setLastRevisionItem(AccessControlWhoLastRevisionItem lastRevisionItem) {
    this.lastRevisionItem = lastRevisionItem;
  }

  /**
   * The change to the expiration date of the WHO item.
   */
  public ModifiedTime getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(ModifiedTime expiresAt) {
    this.expiresAt = expiresAt;
  }

  /**
   * A change to the type of the WHO item (grant or promise).
   */
  public AccessWhoItemType getType() {
    return type;
  }

  public void setType(AccessWhoItemType type) {
    this.type = type;
  }

  /**
   * A change to the promise duration.
   */
  public ModifiedDuration getPromiseDuration() {
    return promiseDuration;
  }

  public void setPromiseDuration(ModifiedDuration promiseDuration) {
    this.promiseDuration = promiseDuration;
  }

  @Override
  public String toString() {
    return "AccessControlWhoAuditLog{itemId='" + itemId + "', itemType='" + itemType + "', item='" + item + "', lastRevisionItem='" + lastRevisionItem + "', expiresAt='" + expiresAt + "', type='" + type + "', promiseDuration='" + promiseDuration + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhoAuditLog that = (AccessControlWhoAuditLog) o;
    return Objects.equals(itemId, that.itemId) &&
        Objects.equals(itemType, that.itemType) &&
        Objects.equals(item, that.item) &&
        Objects.equals(lastRevisionItem, that.lastRevisionItem) &&
        Objects.equals(expiresAt, that.expiresAt) &&
        Objects.equals(type, that.type) &&
        Objects.equals(promiseDuration, that.promiseDuration);
  }

  @Override
  public int hashCode() {
    return Objects.hash(itemId, itemType, item, lastRevisionItem, expiresAt, type, promiseDuration);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the WHO item that was changed.
     */
    private String itemId;

    /**
     * The type of the WHO item.
     */
    private WhoItemAuditLogType itemType;

    /**
     * The WHO item itself.
     */
    private AccessWhoItemItem item;

    /**
     * The latest (non-deleted) version of the who item.
     */
    private AccessControlWhoLastRevisionItem lastRevisionItem;

    /**
     * The change to the expiration date of the WHO item.
     */
    private ModifiedTime expiresAt;

    /**
     * A change to the type of the WHO item (grant or promise).
     */
    private AccessWhoItemType type;

    /**
     * A change to the promise duration.
     */
    private ModifiedDuration promiseDuration;

    public AccessControlWhoAuditLog build() {
      AccessControlWhoAuditLog result = new AccessControlWhoAuditLog();
      result.itemId = this.itemId;
      result.itemType = this.itemType;
      result.item = this.item;
      result.lastRevisionItem = this.lastRevisionItem;
      result.expiresAt = this.expiresAt;
      result.type = this.type;
      result.promiseDuration = this.promiseDuration;
      return result;
    }

    /**
     * The ID of the WHO item that was changed.
     */
    public Builder itemId(String itemId) {
      this.itemId = itemId;
      return this;
    }

    /**
     * The type of the WHO item.
     */
    public Builder itemType(WhoItemAuditLogType itemType) {
      this.itemType = itemType;
      return this;
    }

    /**
     * The WHO item itself.
     */
    public Builder item(AccessWhoItemItem item) {
      this.item = item;
      return this;
    }

    /**
     * The latest (non-deleted) version of the who item.
     */
    public Builder lastRevisionItem(AccessControlWhoLastRevisionItem lastRevisionItem) {
      this.lastRevisionItem = lastRevisionItem;
      return this;
    }

    /**
     * The change to the expiration date of the WHO item.
     */
    public Builder expiresAt(ModifiedTime expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }

    /**
     * A change to the type of the WHO item (grant or promise).
     */
    public Builder type(AccessWhoItemType type) {
      this.type = type;
      return this;
    }

    /**
     * A change to the promise duration.
     */
    public Builder promiseDuration(ModifiedDuration promiseDuration) {
      this.promiseDuration = promiseDuration;
      return this;
    }
  }
}
