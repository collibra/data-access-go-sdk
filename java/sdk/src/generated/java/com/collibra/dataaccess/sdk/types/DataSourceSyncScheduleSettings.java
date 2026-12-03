package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the schedule settings for the data source synchronizations.
 */
@Generated
public class DataSourceSyncScheduleSettings {
  /**
   * The cron expression for the global synchronization.
   */
  private String global;

  /**
   * If set, this overrides the global cron expression for the data object sync specifically.
   */
  private String dataObjectSync;

  /**
   * If set, this overrides the global cron expression for the identity sync specifically.
   */
  private String identitySync;

  /**
   * If set, this overrides the global cron expression for the access control to target sync specifically.
   */
  private String accessToTargetSync;

  /**
   * If set, this overrides the global cron expression for the access control from target sync specifically.
   */
  private String accessFromTargetSync;

  private String usageSync;

  public DataSourceSyncScheduleSettings() {
  }

  public DataSourceSyncScheduleSettings(String global, String dataObjectSync, String identitySync,
      String accessToTargetSync, String accessFromTargetSync, String usageSync) {
    this.global = global;
    this.dataObjectSync = dataObjectSync;
    this.identitySync = identitySync;
    this.accessToTargetSync = accessToTargetSync;
    this.accessFromTargetSync = accessFromTargetSync;
    this.usageSync = usageSync;
  }

  /**
   * The cron expression for the global synchronization.
   */
  public String getGlobal() {
    return global;
  }

  public void setGlobal(String global) {
    this.global = global;
  }

  /**
   * If set, this overrides the global cron expression for the data object sync specifically.
   */
  public String getDataObjectSync() {
    return dataObjectSync;
  }

  public void setDataObjectSync(String dataObjectSync) {
    this.dataObjectSync = dataObjectSync;
  }

  /**
   * If set, this overrides the global cron expression for the identity sync specifically.
   */
  public String getIdentitySync() {
    return identitySync;
  }

  public void setIdentitySync(String identitySync) {
    this.identitySync = identitySync;
  }

  /**
   * If set, this overrides the global cron expression for the access control to target sync specifically.
   */
  public String getAccessToTargetSync() {
    return accessToTargetSync;
  }

  public void setAccessToTargetSync(String accessToTargetSync) {
    this.accessToTargetSync = accessToTargetSync;
  }

  /**
   * If set, this overrides the global cron expression for the access control from target sync specifically.
   */
  public String getAccessFromTargetSync() {
    return accessFromTargetSync;
  }

  public void setAccessFromTargetSync(String accessFromTargetSync) {
    this.accessFromTargetSync = accessFromTargetSync;
  }

  public String getUsageSync() {
    return usageSync;
  }

  public void setUsageSync(String usageSync) {
    this.usageSync = usageSync;
  }

  @Override
  public String toString() {
    return "DataSourceSyncScheduleSettings{global='" + global + "', dataObjectSync='" + dataObjectSync + "', identitySync='" + identitySync + "', accessToTargetSync='" + accessToTargetSync + "', accessFromTargetSync='" + accessFromTargetSync + "', usageSync='" + usageSync + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceSyncScheduleSettings that = (DataSourceSyncScheduleSettings) o;
    return Objects.equals(global, that.global) &&
        Objects.equals(dataObjectSync, that.dataObjectSync) &&
        Objects.equals(identitySync, that.identitySync) &&
        Objects.equals(accessToTargetSync, that.accessToTargetSync) &&
        Objects.equals(accessFromTargetSync, that.accessFromTargetSync) &&
        Objects.equals(usageSync, that.usageSync);
  }

  @Override
  public int hashCode() {
    return Objects.hash(global, dataObjectSync, identitySync, accessToTargetSync, accessFromTargetSync, usageSync);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The cron expression for the global synchronization.
     */
    private String global;

    /**
     * If set, this overrides the global cron expression for the data object sync specifically.
     */
    private String dataObjectSync;

    /**
     * If set, this overrides the global cron expression for the identity sync specifically.
     */
    private String identitySync;

    /**
     * If set, this overrides the global cron expression for the access control to target sync specifically.
     */
    private String accessToTargetSync;

    /**
     * If set, this overrides the global cron expression for the access control from target sync specifically.
     */
    private String accessFromTargetSync;

    private String usageSync;

    public DataSourceSyncScheduleSettings build() {
      DataSourceSyncScheduleSettings result = new DataSourceSyncScheduleSettings();
      result.global = this.global;
      result.dataObjectSync = this.dataObjectSync;
      result.identitySync = this.identitySync;
      result.accessToTargetSync = this.accessToTargetSync;
      result.accessFromTargetSync = this.accessFromTargetSync;
      result.usageSync = this.usageSync;
      return result;
    }

    /**
     * The cron expression for the global synchronization.
     */
    public Builder global(String global) {
      this.global = global;
      return this;
    }

    /**
     * If set, this overrides the global cron expression for the data object sync specifically.
     */
    public Builder dataObjectSync(String dataObjectSync) {
      this.dataObjectSync = dataObjectSync;
      return this;
    }

    /**
     * If set, this overrides the global cron expression for the identity sync specifically.
     */
    public Builder identitySync(String identitySync) {
      this.identitySync = identitySync;
      return this;
    }

    /**
     * If set, this overrides the global cron expression for the access control to target sync specifically.
     */
    public Builder accessToTargetSync(String accessToTargetSync) {
      this.accessToTargetSync = accessToTargetSync;
      return this;
    }

    /**
     * If set, this overrides the global cron expression for the access control from target sync specifically.
     */
    public Builder accessFromTargetSync(String accessFromTargetSync) {
      this.accessFromTargetSync = accessFromTargetSync;
      return this;
    }

    public Builder usageSync(String usageSync) {
      this.usageSync = usageSync;
      return this;
    }
  }
}
