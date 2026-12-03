package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents the synchronization data for an access control on a specific data source.
 */
@Generated
public class SyncData {
  /**
   * The data source this is applicable to
   */
  private DataSource dataSource;

  /**
   * The actual name of the access control in the target system, if applicable.
   */
  private String actualName;

  /**
   * The meta data of the access control type in the target system.
   */
  private AccessControlType accessControlType;

  /**
   * The time of the last successful sync.
   */
  private Instant lastSuccessfulSync;

  private Instant modifiedAt;

  /**
   * The current synchronization status of the access control on the data source.
   */
  private SyncStatus syncStatus;

  /**
   * In case of a mask access control, this indicates the type of mask.
   */
  private MaskType maskType;

  /**
   * Whether the access control is marked as deleted.
   */
  private boolean deleted;

  /**
   * Whether the next export of the access control to this data source carries its full who list, however the connector declared diff support.
   */
  private boolean forceFullExport;

  public SyncData() {
  }

  public SyncData(DataSource dataSource, String actualName, AccessControlType accessControlType,
      Instant lastSuccessfulSync, Instant modifiedAt, SyncStatus syncStatus, MaskType maskType,
      boolean deleted, boolean forceFullExport) {
    this.dataSource = dataSource;
    this.actualName = actualName;
    this.accessControlType = accessControlType;
    this.lastSuccessfulSync = lastSuccessfulSync;
    this.modifiedAt = modifiedAt;
    this.syncStatus = syncStatus;
    this.maskType = maskType;
    this.deleted = deleted;
    this.forceFullExport = forceFullExport;
  }

  /**
   * The data source this is applicable to
   */
  public DataSource getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * The actual name of the access control in the target system, if applicable.
   */
  public String getActualName() {
    return actualName;
  }

  public void setActualName(String actualName) {
    this.actualName = actualName;
  }

  /**
   * The meta data of the access control type in the target system.
   */
  public AccessControlType getAccessControlType() {
    return accessControlType;
  }

  public void setAccessControlType(AccessControlType accessControlType) {
    this.accessControlType = accessControlType;
  }

  /**
   * The time of the last successful sync.
   */
  public Instant getLastSuccessfulSync() {
    return lastSuccessfulSync;
  }

  public void setLastSuccessfulSync(Instant lastSuccessfulSync) {
    this.lastSuccessfulSync = lastSuccessfulSync;
  }

  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  /**
   * The current synchronization status of the access control on the data source.
   */
  public SyncStatus getSyncStatus() {
    return syncStatus;
  }

  public void setSyncStatus(SyncStatus syncStatus) {
    this.syncStatus = syncStatus;
  }

  /**
   * In case of a mask access control, this indicates the type of mask.
   */
  public MaskType getMaskType() {
    return maskType;
  }

  public void setMaskType(MaskType maskType) {
    this.maskType = maskType;
  }

  /**
   * Whether the access control is marked as deleted.
   */
  public boolean getDeleted() {
    return deleted;
  }

  public void setDeleted(boolean deleted) {
    this.deleted = deleted;
  }

  /**
   * Whether the next export of the access control to this data source carries its full who list, however the connector declared diff support.
   */
  public boolean getForceFullExport() {
    return forceFullExport;
  }

  public void setForceFullExport(boolean forceFullExport) {
    this.forceFullExport = forceFullExport;
  }

  @Override
  public String toString() {
    return "SyncData{dataSource='" + dataSource + "', actualName='" + actualName + "', accessControlType='" + accessControlType + "', lastSuccessfulSync='" + lastSuccessfulSync + "', modifiedAt='" + modifiedAt + "', syncStatus='" + syncStatus + "', maskType='" + maskType + "', deleted='" + deleted + "', forceFullExport='" + forceFullExport + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SyncData that = (SyncData) o;
    return Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(actualName, that.actualName) &&
        Objects.equals(accessControlType, that.accessControlType) &&
        Objects.equals(lastSuccessfulSync, that.lastSuccessfulSync) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(syncStatus, that.syncStatus) &&
        Objects.equals(maskType, that.maskType) &&
        deleted == that.deleted &&
        forceFullExport == that.forceFullExport;
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSource, actualName, accessControlType, lastSuccessfulSync, modifiedAt, syncStatus, maskType, deleted, forceFullExport);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The data source this is applicable to
     */
    private DataSource dataSource;

    /**
     * The actual name of the access control in the target system, if applicable.
     */
    private String actualName;

    /**
     * The meta data of the access control type in the target system.
     */
    private AccessControlType accessControlType;

    /**
     * The time of the last successful sync.
     */
    private Instant lastSuccessfulSync;

    private Instant modifiedAt;

    /**
     * The current synchronization status of the access control on the data source.
     */
    private SyncStatus syncStatus;

    /**
     * In case of a mask access control, this indicates the type of mask.
     */
    private MaskType maskType;

    /**
     * Whether the access control is marked as deleted.
     */
    private boolean deleted;

    /**
     * Whether the next export of the access control to this data source carries its full who list, however the connector declared diff support.
     */
    private boolean forceFullExport;

    public SyncData build() {
      SyncData result = new SyncData();
      result.dataSource = this.dataSource;
      result.actualName = this.actualName;
      result.accessControlType = this.accessControlType;
      result.lastSuccessfulSync = this.lastSuccessfulSync;
      result.modifiedAt = this.modifiedAt;
      result.syncStatus = this.syncStatus;
      result.maskType = this.maskType;
      result.deleted = this.deleted;
      result.forceFullExport = this.forceFullExport;
      return result;
    }

    /**
     * The data source this is applicable to
     */
    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * The actual name of the access control in the target system, if applicable.
     */
    public Builder actualName(String actualName) {
      this.actualName = actualName;
      return this;
    }

    /**
     * The meta data of the access control type in the target system.
     */
    public Builder accessControlType(AccessControlType accessControlType) {
      this.accessControlType = accessControlType;
      return this;
    }

    /**
     * The time of the last successful sync.
     */
    public Builder lastSuccessfulSync(Instant lastSuccessfulSync) {
      this.lastSuccessfulSync = lastSuccessfulSync;
      return this;
    }

    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    /**
     * The current synchronization status of the access control on the data source.
     */
    public Builder syncStatus(SyncStatus syncStatus) {
      this.syncStatus = syncStatus;
      return this;
    }

    /**
     * In case of a mask access control, this indicates the type of mask.
     */
    public Builder maskType(MaskType maskType) {
      this.maskType = maskType;
      return this;
    }

    /**
     * Whether the access control is marked as deleted.
     */
    public Builder deleted(boolean deleted) {
      this.deleted = deleted;
      return this;
    }

    /**
     * Whether the next export of the access control to this data source carries its full who list, however the connector declared diff support.
     */
    public Builder forceFullExport(boolean forceFullExport) {
      this.forceFullExport = forceFullExport;
      return this;
    }
  }
}
