package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Boolean;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Represents a synchronization job that is executed on a data source.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class Job implements JobResult {
  /**
   * Unique identifier of the job.
   */
  private String jobId;

  /**
   * The current status of the job.
   */
  private JobStatus status;

  /**
   * The time when this job was last updated.
   */
  private Instant lastUpdate;

  private String agentVersion;

  private String cliVersion;

  /**
   * The time at which this job was started.
   */
  private Instant startTime;

  /**
   * The time at which this job ended.
   */
  private Instant endTime;

  /**
   * The duration of the job (endTime-startTime).
   */
  private Long duration;

  /**
   * The data source on which this job ran.
   */
  private DataSource dataSource;

  /**
   * If true, errors occurred during this job.
   */
  private Boolean hasErrors;

  /**
   * If true, warnings occurred during this job.
   */
  private Boolean hasWarnings;

  /**
   * List the errors that occurred during this job.
   */
  private JobLogMsgConnectionResult errors;

  /**
   * List the tasks that were executed in this job.
   */
  private TaskConnectionResult tasks;

  /**
   * The permission-validation report the agent produced for this job, if any.
   */
  private ValidationReport validationReport;

  /**
   * The identifier of the corresponding job on the Edge site, if this job was started by an Edge agent.
   */
  private UUID edgeJobId;

  public Job() {
  }

  public Job(String jobId, JobStatus status, Instant lastUpdate, String agentVersion,
      String cliVersion, Instant startTime, Instant endTime, Long duration, DataSource dataSource,
      Boolean hasErrors, Boolean hasWarnings, JobLogMsgConnectionResult errors,
      TaskConnectionResult tasks, ValidationReport validationReport, UUID edgeJobId) {
    this.jobId = jobId;
    this.status = status;
    this.lastUpdate = lastUpdate;
    this.agentVersion = agentVersion;
    this.cliVersion = cliVersion;
    this.startTime = startTime;
    this.endTime = endTime;
    this.duration = duration;
    this.dataSource = dataSource;
    this.hasErrors = hasErrors;
    this.hasWarnings = hasWarnings;
    this.errors = errors;
    this.tasks = tasks;
    this.validationReport = validationReport;
    this.edgeJobId = edgeJobId;
  }

  /**
   * Unique identifier of the job.
   */
  public String getJobId() {
    return jobId;
  }

  public void setJobId(String jobId) {
    this.jobId = jobId;
  }

  /**
   * The current status of the job.
   */
  public JobStatus getStatus() {
    return status;
  }

  public void setStatus(JobStatus status) {
    this.status = status;
  }

  /**
   * The time when this job was last updated.
   */
  public Instant getLastUpdate() {
    return lastUpdate;
  }

  public void setLastUpdate(Instant lastUpdate) {
    this.lastUpdate = lastUpdate;
  }

  public String getAgentVersion() {
    return agentVersion;
  }

  public void setAgentVersion(String agentVersion) {
    this.agentVersion = agentVersion;
  }

  public String getCliVersion() {
    return cliVersion;
  }

  public void setCliVersion(String cliVersion) {
    this.cliVersion = cliVersion;
  }

  /**
   * The time at which this job was started.
   */
  public Instant getStartTime() {
    return startTime;
  }

  public void setStartTime(Instant startTime) {
    this.startTime = startTime;
  }

  /**
   * The time at which this job ended.
   */
  public Instant getEndTime() {
    return endTime;
  }

  public void setEndTime(Instant endTime) {
    this.endTime = endTime;
  }

  /**
   * The duration of the job (endTime-startTime).
   */
  public Long getDuration() {
    return duration;
  }

  public void setDuration(Long duration) {
    this.duration = duration;
  }

  /**
   * The data source on which this job ran.
   */
  public DataSource getDataSource() {
    return dataSource;
  }

  public void setDataSource(DataSource dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * If true, errors occurred during this job.
   */
  public Boolean getHasErrors() {
    return hasErrors;
  }

  public void setHasErrors(Boolean hasErrors) {
    this.hasErrors = hasErrors;
  }

  /**
   * If true, warnings occurred during this job.
   */
  public Boolean getHasWarnings() {
    return hasWarnings;
  }

  public void setHasWarnings(Boolean hasWarnings) {
    this.hasWarnings = hasWarnings;
  }

  /**
   * List the errors that occurred during this job.
   */
  public JobLogMsgConnectionResult getErrors() {
    return errors;
  }

  public void setErrors(JobLogMsgConnectionResult errors) {
    this.errors = errors;
  }

  /**
   * List the tasks that were executed in this job.
   */
  public TaskConnectionResult getTasks() {
    return tasks;
  }

  public void setTasks(TaskConnectionResult tasks) {
    this.tasks = tasks;
  }

  /**
   * The permission-validation report the agent produced for this job, if any.
   */
  public ValidationReport getValidationReport() {
    return validationReport;
  }

  public void setValidationReport(ValidationReport validationReport) {
    this.validationReport = validationReport;
  }

  /**
   * The identifier of the corresponding job on the Edge site, if this job was started by an Edge agent.
   */
  public UUID getEdgeJobId() {
    return edgeJobId;
  }

  public void setEdgeJobId(UUID edgeJobId) {
    this.edgeJobId = edgeJobId;
  }

  @Override
  public String toString() {
    return "Job{jobId='" + jobId + "', status='" + status + "', lastUpdate='" + lastUpdate + "', agentVersion='" + agentVersion + "', cliVersion='" + cliVersion + "', startTime='" + startTime + "', endTime='" + endTime + "', duration='" + duration + "', dataSource='" + dataSource + "', hasErrors='" + hasErrors + "', hasWarnings='" + hasWarnings + "', errors='" + errors + "', tasks='" + tasks + "', validationReport='" + validationReport + "', edgeJobId='" + edgeJobId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Job that = (Job) o;
    return Objects.equals(jobId, that.jobId) &&
        Objects.equals(status, that.status) &&
        Objects.equals(lastUpdate, that.lastUpdate) &&
        Objects.equals(agentVersion, that.agentVersion) &&
        Objects.equals(cliVersion, that.cliVersion) &&
        Objects.equals(startTime, that.startTime) &&
        Objects.equals(endTime, that.endTime) &&
        Objects.equals(duration, that.duration) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(hasErrors, that.hasErrors) &&
        Objects.equals(hasWarnings, that.hasWarnings) &&
        Objects.equals(errors, that.errors) &&
        Objects.equals(tasks, that.tasks) &&
        Objects.equals(validationReport, that.validationReport) &&
        Objects.equals(edgeJobId, that.edgeJobId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(jobId, status, lastUpdate, agentVersion, cliVersion, startTime, endTime, duration, dataSource, hasErrors, hasWarnings, errors, tasks, validationReport, edgeJobId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Unique identifier of the job.
     */
    private String jobId;

    /**
     * The current status of the job.
     */
    private JobStatus status;

    /**
     * The time when this job was last updated.
     */
    private Instant lastUpdate;

    private String agentVersion;

    private String cliVersion;

    /**
     * The time at which this job was started.
     */
    private Instant startTime;

    /**
     * The time at which this job ended.
     */
    private Instant endTime;

    /**
     * The duration of the job (endTime-startTime).
     */
    private Long duration;

    /**
     * The data source on which this job ran.
     */
    private DataSource dataSource;

    /**
     * If true, errors occurred during this job.
     */
    private Boolean hasErrors;

    /**
     * If true, warnings occurred during this job.
     */
    private Boolean hasWarnings;

    /**
     * List the errors that occurred during this job.
     */
    private JobLogMsgConnectionResult errors;

    /**
     * List the tasks that were executed in this job.
     */
    private TaskConnectionResult tasks;

    /**
     * The permission-validation report the agent produced for this job, if any.
     */
    private ValidationReport validationReport;

    /**
     * The identifier of the corresponding job on the Edge site, if this job was started by an Edge agent.
     */
    private UUID edgeJobId;

    public Job build() {
      Job result = new Job();
      result.jobId = this.jobId;
      result.status = this.status;
      result.lastUpdate = this.lastUpdate;
      result.agentVersion = this.agentVersion;
      result.cliVersion = this.cliVersion;
      result.startTime = this.startTime;
      result.endTime = this.endTime;
      result.duration = this.duration;
      result.dataSource = this.dataSource;
      result.hasErrors = this.hasErrors;
      result.hasWarnings = this.hasWarnings;
      result.errors = this.errors;
      result.tasks = this.tasks;
      result.validationReport = this.validationReport;
      result.edgeJobId = this.edgeJobId;
      return result;
    }

    /**
     * Unique identifier of the job.
     */
    public Builder jobId(String jobId) {
      this.jobId = jobId;
      return this;
    }

    /**
     * The current status of the job.
     */
    public Builder status(JobStatus status) {
      this.status = status;
      return this;
    }

    /**
     * The time when this job was last updated.
     */
    public Builder lastUpdate(Instant lastUpdate) {
      this.lastUpdate = lastUpdate;
      return this;
    }

    public Builder agentVersion(String agentVersion) {
      this.agentVersion = agentVersion;
      return this;
    }

    public Builder cliVersion(String cliVersion) {
      this.cliVersion = cliVersion;
      return this;
    }

    /**
     * The time at which this job was started.
     */
    public Builder startTime(Instant startTime) {
      this.startTime = startTime;
      return this;
    }

    /**
     * The time at which this job ended.
     */
    public Builder endTime(Instant endTime) {
      this.endTime = endTime;
      return this;
    }

    /**
     * The duration of the job (endTime-startTime).
     */
    public Builder duration(Long duration) {
      this.duration = duration;
      return this;
    }

    /**
     * The data source on which this job ran.
     */
    public Builder dataSource(DataSource dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * If true, errors occurred during this job.
     */
    public Builder hasErrors(Boolean hasErrors) {
      this.hasErrors = hasErrors;
      return this;
    }

    /**
     * If true, warnings occurred during this job.
     */
    public Builder hasWarnings(Boolean hasWarnings) {
      this.hasWarnings = hasWarnings;
      return this;
    }

    /**
     * List the errors that occurred during this job.
     */
    public Builder errors(JobLogMsgConnectionResult errors) {
      this.errors = errors;
      return this;
    }

    /**
     * List the tasks that were executed in this job.
     */
    public Builder tasks(TaskConnectionResult tasks) {
      this.tasks = tasks;
      return this;
    }

    /**
     * The permission-validation report the agent produced for this job, if any.
     */
    public Builder validationReport(ValidationReport validationReport) {
      this.validationReport = validationReport;
      return this;
    }

    /**
     * The identifier of the corresponding job on the Edge site, if this job was started by an Edge agent.
     */
    public Builder edgeJobId(UUID edgeJobId) {
      this.edgeJobId = edgeJobId;
      return this;
    }
  }
}
