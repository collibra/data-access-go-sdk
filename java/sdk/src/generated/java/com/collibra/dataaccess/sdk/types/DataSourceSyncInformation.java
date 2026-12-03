package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DataSourceSyncInformation {
  private SyncStatus status;

  private Task dataSourceLastNonSkippedSync;

  private Task identitiesLastNonSkippedSync;

  private Task dataUsageLastNonSkippedSync;

  private Task accessControlFromTargetLastNonSkippedSync;

  private Task accessControlToTargetLastNonSkippedSync;

  private Task accessControlLastNonSkippedSync;

  private Boolean outOfSyncAccessControls;

  public DataSourceSyncInformation() {
  }

  public DataSourceSyncInformation(SyncStatus status, Task dataSourceLastNonSkippedSync,
      Task identitiesLastNonSkippedSync, Task dataUsageLastNonSkippedSync,
      Task accessControlFromTargetLastNonSkippedSync, Task accessControlToTargetLastNonSkippedSync,
      Task accessControlLastNonSkippedSync, Boolean outOfSyncAccessControls) {
    this.status = status;
    this.dataSourceLastNonSkippedSync = dataSourceLastNonSkippedSync;
    this.identitiesLastNonSkippedSync = identitiesLastNonSkippedSync;
    this.dataUsageLastNonSkippedSync = dataUsageLastNonSkippedSync;
    this.accessControlFromTargetLastNonSkippedSync = accessControlFromTargetLastNonSkippedSync;
    this.accessControlToTargetLastNonSkippedSync = accessControlToTargetLastNonSkippedSync;
    this.accessControlLastNonSkippedSync = accessControlLastNonSkippedSync;
    this.outOfSyncAccessControls = outOfSyncAccessControls;
  }

  public SyncStatus getStatus() {
    return status;
  }

  public void setStatus(SyncStatus status) {
    this.status = status;
  }

  public Task getDataSourceLastNonSkippedSync() {
    return dataSourceLastNonSkippedSync;
  }

  public void setDataSourceLastNonSkippedSync(Task dataSourceLastNonSkippedSync) {
    this.dataSourceLastNonSkippedSync = dataSourceLastNonSkippedSync;
  }

  public Task getIdentitiesLastNonSkippedSync() {
    return identitiesLastNonSkippedSync;
  }

  public void setIdentitiesLastNonSkippedSync(Task identitiesLastNonSkippedSync) {
    this.identitiesLastNonSkippedSync = identitiesLastNonSkippedSync;
  }

  public Task getDataUsageLastNonSkippedSync() {
    return dataUsageLastNonSkippedSync;
  }

  public void setDataUsageLastNonSkippedSync(Task dataUsageLastNonSkippedSync) {
    this.dataUsageLastNonSkippedSync = dataUsageLastNonSkippedSync;
  }

  public Task getAccessControlFromTargetLastNonSkippedSync() {
    return accessControlFromTargetLastNonSkippedSync;
  }

  public void setAccessControlFromTargetLastNonSkippedSync(
      Task accessControlFromTargetLastNonSkippedSync) {
    this.accessControlFromTargetLastNonSkippedSync = accessControlFromTargetLastNonSkippedSync;
  }

  public Task getAccessControlToTargetLastNonSkippedSync() {
    return accessControlToTargetLastNonSkippedSync;
  }

  public void setAccessControlToTargetLastNonSkippedSync(
      Task accessControlToTargetLastNonSkippedSync) {
    this.accessControlToTargetLastNonSkippedSync = accessControlToTargetLastNonSkippedSync;
  }

  public Task getAccessControlLastNonSkippedSync() {
    return accessControlLastNonSkippedSync;
  }

  public void setAccessControlLastNonSkippedSync(Task accessControlLastNonSkippedSync) {
    this.accessControlLastNonSkippedSync = accessControlLastNonSkippedSync;
  }

  public Boolean getOutOfSyncAccessControls() {
    return outOfSyncAccessControls;
  }

  public void setOutOfSyncAccessControls(Boolean outOfSyncAccessControls) {
    this.outOfSyncAccessControls = outOfSyncAccessControls;
  }

  @Override
  public String toString() {
    return "DataSourceSyncInformation{status='" + status + "', dataSourceLastNonSkippedSync='" + dataSourceLastNonSkippedSync + "', identitiesLastNonSkippedSync='" + identitiesLastNonSkippedSync + "', dataUsageLastNonSkippedSync='" + dataUsageLastNonSkippedSync + "', accessControlFromTargetLastNonSkippedSync='" + accessControlFromTargetLastNonSkippedSync + "', accessControlToTargetLastNonSkippedSync='" + accessControlToTargetLastNonSkippedSync + "', accessControlLastNonSkippedSync='" + accessControlLastNonSkippedSync + "', outOfSyncAccessControls='" + outOfSyncAccessControls + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceSyncInformation that = (DataSourceSyncInformation) o;
    return Objects.equals(status, that.status) &&
        Objects.equals(dataSourceLastNonSkippedSync, that.dataSourceLastNonSkippedSync) &&
        Objects.equals(identitiesLastNonSkippedSync, that.identitiesLastNonSkippedSync) &&
        Objects.equals(dataUsageLastNonSkippedSync, that.dataUsageLastNonSkippedSync) &&
        Objects.equals(accessControlFromTargetLastNonSkippedSync, that.accessControlFromTargetLastNonSkippedSync) &&
        Objects.equals(accessControlToTargetLastNonSkippedSync, that.accessControlToTargetLastNonSkippedSync) &&
        Objects.equals(accessControlLastNonSkippedSync, that.accessControlLastNonSkippedSync) &&
        Objects.equals(outOfSyncAccessControls, that.outOfSyncAccessControls);
  }

  @Override
  public int hashCode() {
    return Objects.hash(status, dataSourceLastNonSkippedSync, identitiesLastNonSkippedSync, dataUsageLastNonSkippedSync, accessControlFromTargetLastNonSkippedSync, accessControlToTargetLastNonSkippedSync, accessControlLastNonSkippedSync, outOfSyncAccessControls);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private SyncStatus status;

    private Task dataSourceLastNonSkippedSync;

    private Task identitiesLastNonSkippedSync;

    private Task dataUsageLastNonSkippedSync;

    private Task accessControlFromTargetLastNonSkippedSync;

    private Task accessControlToTargetLastNonSkippedSync;

    private Task accessControlLastNonSkippedSync;

    private Boolean outOfSyncAccessControls;

    public DataSourceSyncInformation build() {
      DataSourceSyncInformation result = new DataSourceSyncInformation();
      result.status = this.status;
      result.dataSourceLastNonSkippedSync = this.dataSourceLastNonSkippedSync;
      result.identitiesLastNonSkippedSync = this.identitiesLastNonSkippedSync;
      result.dataUsageLastNonSkippedSync = this.dataUsageLastNonSkippedSync;
      result.accessControlFromTargetLastNonSkippedSync = this.accessControlFromTargetLastNonSkippedSync;
      result.accessControlToTargetLastNonSkippedSync = this.accessControlToTargetLastNonSkippedSync;
      result.accessControlLastNonSkippedSync = this.accessControlLastNonSkippedSync;
      result.outOfSyncAccessControls = this.outOfSyncAccessControls;
      return result;
    }

    public Builder status(SyncStatus status) {
      this.status = status;
      return this;
    }

    public Builder dataSourceLastNonSkippedSync(Task dataSourceLastNonSkippedSync) {
      this.dataSourceLastNonSkippedSync = dataSourceLastNonSkippedSync;
      return this;
    }

    public Builder identitiesLastNonSkippedSync(Task identitiesLastNonSkippedSync) {
      this.identitiesLastNonSkippedSync = identitiesLastNonSkippedSync;
      return this;
    }

    public Builder dataUsageLastNonSkippedSync(Task dataUsageLastNonSkippedSync) {
      this.dataUsageLastNonSkippedSync = dataUsageLastNonSkippedSync;
      return this;
    }

    public Builder accessControlFromTargetLastNonSkippedSync(
        Task accessControlFromTargetLastNonSkippedSync) {
      this.accessControlFromTargetLastNonSkippedSync = accessControlFromTargetLastNonSkippedSync;
      return this;
    }

    public Builder accessControlToTargetLastNonSkippedSync(
        Task accessControlToTargetLastNonSkippedSync) {
      this.accessControlToTargetLastNonSkippedSync = accessControlToTargetLastNonSkippedSync;
      return this;
    }

    public Builder accessControlLastNonSkippedSync(Task accessControlLastNonSkippedSync) {
      this.accessControlLastNonSkippedSync = accessControlLastNonSkippedSync;
      return this;
    }

    public Builder outOfSyncAccessControls(Boolean outOfSyncAccessControls) {
      this.outOfSyncAccessControls = outOfSyncAccessControls;
      return this;
    }
  }
}
