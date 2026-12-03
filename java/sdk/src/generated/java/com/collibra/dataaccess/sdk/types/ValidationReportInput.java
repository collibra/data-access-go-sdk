package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

@Generated
public class ValidationReportInput {
  private String jobId;

  private String dataSourceId;

  private Instant eventTime;

  private List<RequirementCheckInput> globalChecks;

  private List<SyncerValidationInput> syncers;

  public ValidationReportInput() {
  }

  public ValidationReportInput(String jobId, String dataSourceId, Instant eventTime,
      List<RequirementCheckInput> globalChecks, List<SyncerValidationInput> syncers) {
    this.jobId = jobId;
    this.dataSourceId = dataSourceId;
    this.eventTime = eventTime;
    this.globalChecks = globalChecks;
    this.syncers = syncers;
  }

  public String getJobId() {
    return jobId;
  }

  public void setJobId(String jobId) {
    this.jobId = jobId;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public Instant getEventTime() {
    return eventTime;
  }

  public void setEventTime(Instant eventTime) {
    this.eventTime = eventTime;
  }

  public List<RequirementCheckInput> getGlobalChecks() {
    return globalChecks;
  }

  public void setGlobalChecks(List<RequirementCheckInput> globalChecks) {
    this.globalChecks = globalChecks;
  }

  public List<SyncerValidationInput> getSyncers() {
    return syncers;
  }

  public void setSyncers(List<SyncerValidationInput> syncers) {
    this.syncers = syncers;
  }

  @Override
  public String toString() {
    return "ValidationReportInput{jobId='" + jobId + "', dataSourceId='" + dataSourceId + "', eventTime='" + eventTime + "', globalChecks='" + globalChecks + "', syncers='" + syncers + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ValidationReportInput that = (ValidationReportInput) o;
    return Objects.equals(jobId, that.jobId) &&
        Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(eventTime, that.eventTime) &&
        Objects.equals(globalChecks, that.globalChecks) &&
        Objects.equals(syncers, that.syncers);
  }

  @Override
  public int hashCode() {
    return Objects.hash(jobId, dataSourceId, eventTime, globalChecks, syncers);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String jobId;

    private String dataSourceId;

    private Instant eventTime;

    private List<RequirementCheckInput> globalChecks;

    private List<SyncerValidationInput> syncers;

    public ValidationReportInput build() {
      ValidationReportInput result = new ValidationReportInput();
      result.jobId = this.jobId;
      result.dataSourceId = this.dataSourceId;
      result.eventTime = this.eventTime;
      result.globalChecks = this.globalChecks;
      result.syncers = this.syncers;
      return result;
    }

    public Builder jobId(String jobId) {
      this.jobId = jobId;
      return this;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder eventTime(Instant eventTime) {
      this.eventTime = eventTime;
      return this;
    }

    public Builder globalChecks(List<RequirementCheckInput> globalChecks) {
      this.globalChecks = globalChecks;
      return this;
    }

    public Builder syncers(List<SyncerValidationInput> syncers) {
      this.syncers = syncers;
      return this;
    }
  }
}
