package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to request a manual sync of a data source.
 */
@Generated
public class DataSourceSyncRequest {
  /**
   * The ID of the data source to sync.
   */
  private String dataSourceId;

  /**
   * Boolean to indicate if the data objects needs to be synced or not.
   */
  private boolean dataObjectSync;

  /**
   * Boolean to indicate if access from target needs to be synced or not.
   */
  private boolean dataAccessFromTargetSync;

  /**
   * Boolean to indicate if access to target needs to be synced or not.
   */
  private boolean dataAccessToTargetSync;

  /**
   * Boolean to indicate if identities needs to be synced or not.
   */
  private boolean identitySync;

  /**
   * Deprecated: no longer used; data usage sync is triggered by the shared Data Usage Service, not Data Access. Accepted and ignored for backward compatibility. Will be removed no earlier than release 2027.09.
   */
  private boolean dataUsageSync;

  /**
   * Optional: the ID of the data object to sync. That means that, if this is specified, the import will be run with `DeleteUntouched=false`, so no cleanup will be done of removed data objects.
   */
  private String dataObjectParent;

  /**
   * Optional: When DataObjectParent is provided, this boolean can indicate whether we need to ignore all the existing child data objects of the parent or not (also look for new descendants there).
   */
  private Boolean excludeExisting;

  public DataSourceSyncRequest() {
  }

  public DataSourceSyncRequest(String dataSourceId, boolean dataObjectSync,
      boolean dataAccessFromTargetSync, boolean dataAccessToTargetSync, boolean identitySync,
      boolean dataUsageSync, String dataObjectParent, Boolean excludeExisting) {
    this.dataSourceId = dataSourceId;
    this.dataObjectSync = dataObjectSync;
    this.dataAccessFromTargetSync = dataAccessFromTargetSync;
    this.dataAccessToTargetSync = dataAccessToTargetSync;
    this.identitySync = identitySync;
    this.dataUsageSync = dataUsageSync;
    this.dataObjectParent = dataObjectParent;
    this.excludeExisting = excludeExisting;
  }

  /**
   * The ID of the data source to sync.
   */
  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  /**
   * Boolean to indicate if the data objects needs to be synced or not.
   */
  public boolean getDataObjectSync() {
    return dataObjectSync;
  }

  public void setDataObjectSync(boolean dataObjectSync) {
    this.dataObjectSync = dataObjectSync;
  }

  /**
   * Boolean to indicate if access from target needs to be synced or not.
   */
  public boolean getDataAccessFromTargetSync() {
    return dataAccessFromTargetSync;
  }

  public void setDataAccessFromTargetSync(boolean dataAccessFromTargetSync) {
    this.dataAccessFromTargetSync = dataAccessFromTargetSync;
  }

  /**
   * Boolean to indicate if access to target needs to be synced or not.
   */
  public boolean getDataAccessToTargetSync() {
    return dataAccessToTargetSync;
  }

  public void setDataAccessToTargetSync(boolean dataAccessToTargetSync) {
    this.dataAccessToTargetSync = dataAccessToTargetSync;
  }

  /**
   * Boolean to indicate if identities needs to be synced or not.
   */
  public boolean getIdentitySync() {
    return identitySync;
  }

  public void setIdentitySync(boolean identitySync) {
    this.identitySync = identitySync;
  }

  /**
   * Deprecated: no longer used; data usage sync is triggered by the shared Data Usage Service, not Data Access. Accepted and ignored for backward compatibility. Will be removed no earlier than release 2027.09.
   */
  public boolean getDataUsageSync() {
    return dataUsageSync;
  }

  public void setDataUsageSync(boolean dataUsageSync) {
    this.dataUsageSync = dataUsageSync;
  }

  /**
   * Optional: the ID of the data object to sync. That means that, if this is specified, the import will be run with `DeleteUntouched=false`, so no cleanup will be done of removed data objects.
   */
  public String getDataObjectParent() {
    return dataObjectParent;
  }

  public void setDataObjectParent(String dataObjectParent) {
    this.dataObjectParent = dataObjectParent;
  }

  /**
   * Optional: When DataObjectParent is provided, this boolean can indicate whether we need to ignore all the existing child data objects of the parent or not (also look for new descendants there).
   */
  public Boolean getExcludeExisting() {
    return excludeExisting;
  }

  public void setExcludeExisting(Boolean excludeExisting) {
    this.excludeExisting = excludeExisting;
  }

  @Override
  public String toString() {
    return "DataSourceSyncRequest{dataSourceId='" + dataSourceId + "', dataObjectSync='" + dataObjectSync + "', dataAccessFromTargetSync='" + dataAccessFromTargetSync + "', dataAccessToTargetSync='" + dataAccessToTargetSync + "', identitySync='" + identitySync + "', dataUsageSync='" + dataUsageSync + "', dataObjectParent='" + dataObjectParent + "', excludeExisting='" + excludeExisting + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceSyncRequest that = (DataSourceSyncRequest) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        dataObjectSync == that.dataObjectSync &&
        dataAccessFromTargetSync == that.dataAccessFromTargetSync &&
        dataAccessToTargetSync == that.dataAccessToTargetSync &&
        identitySync == that.identitySync &&
        dataUsageSync == that.dataUsageSync &&
        Objects.equals(dataObjectParent, that.dataObjectParent) &&
        Objects.equals(excludeExisting, that.excludeExisting);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, dataObjectSync, dataAccessFromTargetSync, dataAccessToTargetSync, identitySync, dataUsageSync, dataObjectParent, excludeExisting);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the data source to sync.
     */
    private String dataSourceId;

    /**
     * Boolean to indicate if the data objects needs to be synced or not.
     */
    private boolean dataObjectSync;

    /**
     * Boolean to indicate if access from target needs to be synced or not.
     */
    private boolean dataAccessFromTargetSync;

    /**
     * Boolean to indicate if access to target needs to be synced or not.
     */
    private boolean dataAccessToTargetSync;

    /**
     * Boolean to indicate if identities needs to be synced or not.
     */
    private boolean identitySync;

    /**
     * Deprecated: no longer used; data usage sync is triggered by the shared Data Usage Service, not Data Access. Accepted and ignored for backward compatibility. Will be removed no earlier than release 2027.09.
     */
    private boolean dataUsageSync;

    /**
     * Optional: the ID of the data object to sync. That means that, if this is specified, the import will be run with `DeleteUntouched=false`, so no cleanup will be done of removed data objects.
     */
    private String dataObjectParent;

    /**
     * Optional: When DataObjectParent is provided, this boolean can indicate whether we need to ignore all the existing child data objects of the parent or not (also look for new descendants there).
     */
    private Boolean excludeExisting;

    public DataSourceSyncRequest build() {
      DataSourceSyncRequest result = new DataSourceSyncRequest();
      result.dataSourceId = this.dataSourceId;
      result.dataObjectSync = this.dataObjectSync;
      result.dataAccessFromTargetSync = this.dataAccessFromTargetSync;
      result.dataAccessToTargetSync = this.dataAccessToTargetSync;
      result.identitySync = this.identitySync;
      result.dataUsageSync = this.dataUsageSync;
      result.dataObjectParent = this.dataObjectParent;
      result.excludeExisting = this.excludeExisting;
      return result;
    }

    /**
     * The ID of the data source to sync.
     */
    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    /**
     * Boolean to indicate if the data objects needs to be synced or not.
     */
    public Builder dataObjectSync(boolean dataObjectSync) {
      this.dataObjectSync = dataObjectSync;
      return this;
    }

    /**
     * Boolean to indicate if access from target needs to be synced or not.
     */
    public Builder dataAccessFromTargetSync(boolean dataAccessFromTargetSync) {
      this.dataAccessFromTargetSync = dataAccessFromTargetSync;
      return this;
    }

    /**
     * Boolean to indicate if access to target needs to be synced or not.
     */
    public Builder dataAccessToTargetSync(boolean dataAccessToTargetSync) {
      this.dataAccessToTargetSync = dataAccessToTargetSync;
      return this;
    }

    /**
     * Boolean to indicate if identities needs to be synced or not.
     */
    public Builder identitySync(boolean identitySync) {
      this.identitySync = identitySync;
      return this;
    }

    /**
     * Deprecated: no longer used; data usage sync is triggered by the shared Data Usage Service, not Data Access. Accepted and ignored for backward compatibility. Will be removed no earlier than release 2027.09.
     */
    public Builder dataUsageSync(boolean dataUsageSync) {
      this.dataUsageSync = dataUsageSync;
      return this;
    }

    /**
     * Optional: the ID of the data object to sync. That means that, if this is specified, the import will be run with `DeleteUntouched=false`, so no cleanup will be done of removed data objects.
     */
    public Builder dataObjectParent(String dataObjectParent) {
      this.dataObjectParent = dataObjectParent;
      return this;
    }

    /**
     * Optional: When DataObjectParent is provided, this boolean can indicate whether we need to ignore all the existing child data objects of the parent or not (also look for new descendants there).
     */
    public Builder excludeExisting(Boolean excludeExisting) {
      this.excludeExisting = excludeExisting;
      return this;
    }
  }
}
