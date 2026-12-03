package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents an item in the WHO list of an access control.
 */
@Generated
public class AccessWhoItem {
  /**
   * The actual item in the WHO list.
   */
  private AccessWhoItemItem item;

  private DataObject sharedTarget;

  /**
   * The optional expiration time for this WHO item.
   */
  private Instant expiresAt;

  /**
   * Determines whether the access is granted directly or only as a promise (pre-approval).
   */
  private AccessWhoItemType type;

  /**
   * In case `type=WhoPromise`, this indicates the duration of the grant when access to a promise is requested.
   */
  private Long promiseDuration;

  /**
   * Identifies how the WHO relationship was provisioned. `Internal` covers regular/manually-managed WHO links.
   */
  private AccessWhoSource whoSource;

  /**
   * Whether the user holds an account in every data source the access control is deployed to; an account on the parent of a data source counts for it. Null when the WHO item is not a user. True when the access control is deployed to no data source.
   */
  private Boolean hasAccountInAllDataSources;

  public AccessWhoItem() {
  }

  public AccessWhoItem(AccessWhoItemItem item, DataObject sharedTarget, Instant expiresAt,
      AccessWhoItemType type, Long promiseDuration, AccessWhoSource whoSource,
      Boolean hasAccountInAllDataSources) {
    this.item = item;
    this.sharedTarget = sharedTarget;
    this.expiresAt = expiresAt;
    this.type = type;
    this.promiseDuration = promiseDuration;
    this.whoSource = whoSource;
    this.hasAccountInAllDataSources = hasAccountInAllDataSources;
  }

  /**
   * The actual item in the WHO list.
   */
  public AccessWhoItemItem getItem() {
    return item;
  }

  public void setItem(AccessWhoItemItem item) {
    this.item = item;
  }

  public DataObject getSharedTarget() {
    return sharedTarget;
  }

  public void setSharedTarget(DataObject sharedTarget) {
    this.sharedTarget = sharedTarget;
  }

  /**
   * The optional expiration time for this WHO item.
   */
  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  /**
   * Determines whether the access is granted directly or only as a promise (pre-approval).
   */
  public AccessWhoItemType getType() {
    return type;
  }

  public void setType(AccessWhoItemType type) {
    this.type = type;
  }

  /**
   * In case `type=WhoPromise`, this indicates the duration of the grant when access to a promise is requested.
   */
  public Long getPromiseDuration() {
    return promiseDuration;
  }

  public void setPromiseDuration(Long promiseDuration) {
    this.promiseDuration = promiseDuration;
  }

  /**
   * Identifies how the WHO relationship was provisioned. `Internal` covers regular/manually-managed WHO links.
   */
  public AccessWhoSource getWhoSource() {
    return whoSource;
  }

  public void setWhoSource(AccessWhoSource whoSource) {
    this.whoSource = whoSource;
  }

  /**
   * Whether the user holds an account in every data source the access control is deployed to; an account on the parent of a data source counts for it. Null when the WHO item is not a user. True when the access control is deployed to no data source.
   */
  public Boolean getHasAccountInAllDataSources() {
    return hasAccountInAllDataSources;
  }

  public void setHasAccountInAllDataSources(Boolean hasAccountInAllDataSources) {
    this.hasAccountInAllDataSources = hasAccountInAllDataSources;
  }

  @Override
  public String toString() {
    return "AccessWhoItem{item='" + item + "', sharedTarget='" + sharedTarget + "', expiresAt='" + expiresAt + "', type='" + type + "', promiseDuration='" + promiseDuration + "', whoSource='" + whoSource + "', hasAccountInAllDataSources='" + hasAccountInAllDataSources + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessWhoItem that = (AccessWhoItem) o;
    return Objects.equals(item, that.item) &&
        Objects.equals(sharedTarget, that.sharedTarget) &&
        Objects.equals(expiresAt, that.expiresAt) &&
        Objects.equals(type, that.type) &&
        Objects.equals(promiseDuration, that.promiseDuration) &&
        Objects.equals(whoSource, that.whoSource) &&
        Objects.equals(hasAccountInAllDataSources, that.hasAccountInAllDataSources);
  }

  @Override
  public int hashCode() {
    return Objects.hash(item, sharedTarget, expiresAt, type, promiseDuration, whoSource, hasAccountInAllDataSources);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The actual item in the WHO list.
     */
    private AccessWhoItemItem item;

    private DataObject sharedTarget;

    /**
     * The optional expiration time for this WHO item.
     */
    private Instant expiresAt;

    /**
     * Determines whether the access is granted directly or only as a promise (pre-approval).
     */
    private AccessWhoItemType type;

    /**
     * In case `type=WhoPromise`, this indicates the duration of the grant when access to a promise is requested.
     */
    private Long promiseDuration;

    /**
     * Identifies how the WHO relationship was provisioned. `Internal` covers regular/manually-managed WHO links.
     */
    private AccessWhoSource whoSource;

    /**
     * Whether the user holds an account in every data source the access control is deployed to; an account on the parent of a data source counts for it. Null when the WHO item is not a user. True when the access control is deployed to no data source.
     */
    private Boolean hasAccountInAllDataSources;

    public AccessWhoItem build() {
      AccessWhoItem result = new AccessWhoItem();
      result.item = this.item;
      result.sharedTarget = this.sharedTarget;
      result.expiresAt = this.expiresAt;
      result.type = this.type;
      result.promiseDuration = this.promiseDuration;
      result.whoSource = this.whoSource;
      result.hasAccountInAllDataSources = this.hasAccountInAllDataSources;
      return result;
    }

    /**
     * The actual item in the WHO list.
     */
    public Builder item(AccessWhoItemItem item) {
      this.item = item;
      return this;
    }

    public Builder sharedTarget(DataObject sharedTarget) {
      this.sharedTarget = sharedTarget;
      return this;
    }

    /**
     * The optional expiration time for this WHO item.
     */
    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }

    /**
     * Determines whether the access is granted directly or only as a promise (pre-approval).
     */
    public Builder type(AccessWhoItemType type) {
      this.type = type;
      return this;
    }

    /**
     * In case `type=WhoPromise`, this indicates the duration of the grant when access to a promise is requested.
     */
    public Builder promiseDuration(Long promiseDuration) {
      this.promiseDuration = promiseDuration;
      return this;
    }

    /**
     * Identifies how the WHO relationship was provisioned. `Internal` covers regular/manually-managed WHO links.
     */
    public Builder whoSource(AccessWhoSource whoSource) {
      this.whoSource = whoSource;
      return this;
    }

    /**
     * Whether the user holds an account in every data source the access control is deployed to; an account on the parent of a data source counts for it. Null when the WHO item is not a user. True when the access control is deployed to no data source.
     */
    public Builder hasAccountInAllDataSources(Boolean hasAccountInAllDataSources) {
      this.hasAccountInAllDataSources = hasAccountInAllDataSources;
      return this;
    }
  }
}
