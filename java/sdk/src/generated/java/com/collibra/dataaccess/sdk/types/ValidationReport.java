package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * The full capability tree produced by the agent before a sync.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class ValidationReport implements ValidationReportResult {
  /**
   * The job this report was produced for.
   */
  private JobResult job;

  /**
   * The data source this report applies to.
   */
  private DataSourceResult dataSource;

  private Instant eventTime;

  /**
   * Connection-level requirements.
   */
  private List<RequirementCheck> globalChecks;

  private List<SyncerValidation> syncers;

  public ValidationReport() {
  }

  public ValidationReport(JobResult job, DataSourceResult dataSource, Instant eventTime,
      List<RequirementCheck> globalChecks, List<SyncerValidation> syncers) {
    this.job = job;
    this.dataSource = dataSource;
    this.eventTime = eventTime;
    this.globalChecks = globalChecks;
    this.syncers = syncers;
  }

  /**
   * The job this report was produced for.
   */
  public JobResult getJob() {
    return job;
  }

  public void setJob(JobResult job) {
    this.job = job;
  }

  /**
   * The data source this report applies to.
   */
  public DataSourceResult getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSourceResult dataSource) {
    this.dataSource = dataSource;
  }

  public Instant getEventTime() {
    return eventTime;
  }

  public void setEventTime(Instant eventTime) {
    this.eventTime = eventTime;
  }

  /**
   * Connection-level requirements.
   */
  public List<RequirementCheck> getGlobalChecks() {
    return globalChecks;
  }

  public void setGlobalChecks(List<RequirementCheck> globalChecks) {
    this.globalChecks = globalChecks;
  }

  public List<SyncerValidation> getSyncers() {
    return syncers;
  }

  public void setSyncers(List<SyncerValidation> syncers) {
    this.syncers = syncers;
  }

  @Override
  public String toString() {
    return "ValidationReport{job='" + job + "', dataSource='" + dataSource + "', eventTime='" + eventTime + "', globalChecks='" + globalChecks + "', syncers='" + syncers + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ValidationReport that = (ValidationReport) o;
    return Objects.equals(job, that.job) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(eventTime, that.eventTime) &&
        Objects.equals(globalChecks, that.globalChecks) &&
        Objects.equals(syncers, that.syncers);
  }

  @Override
  public int hashCode() {
    return Objects.hash(job, dataSource, eventTime, globalChecks, syncers);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The job this report was produced for.
     */
    private JobResult job;

    /**
     * The data source this report applies to.
     */
    private DataSourceResult dataSource;

    private Instant eventTime;

    /**
     * Connection-level requirements.
     */
    private List<RequirementCheck> globalChecks;

    private List<SyncerValidation> syncers;

    public ValidationReport build() {
      ValidationReport result = new ValidationReport();
      result.job = this.job;
      result.dataSource = this.dataSource;
      result.eventTime = this.eventTime;
      result.globalChecks = this.globalChecks;
      result.syncers = this.syncers;
      return result;
    }

    /**
     * The job this report was produced for.
     */
    public Builder job(JobResult job) {
      this.job = job;
      return this;
    }

    /**
     * The data source this report applies to.
     */
    public Builder dataSource(DataSourceResult dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    public Builder eventTime(Instant eventTime) {
      this.eventTime = eventTime;
      return this;
    }

    /**
     * Connection-level requirements.
     */
    public Builder globalChecks(List<RequirementCheck> globalChecks) {
      this.globalChecks = globalChecks;
      return this;
    }

    public Builder syncers(List<SyncerValidation> syncers) {
      this.syncers = syncers;
      return this;
    }
  }
}
