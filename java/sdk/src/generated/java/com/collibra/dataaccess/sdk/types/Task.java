package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents a task in a job.
 */
@Generated
public class Task {
  /**
   * The ID of the job the task belongs to.
   */
  private String jobId;

  /**
   * The type of the task
   */
  private String jobType;

  /**
   * The current status of the task.
   */
  private TaskStatus status;

  /**
   * The time when this task was last updated.
   */
  private Instant lastUpdate;

  /**
   * The status change events for this task.
   */
  private List<TaskEvent> events;

  /**
   * The time when this task started.
   */
  private Instant startTime;

  /**
   * The time when this task ended.
   */
  private Instant endTime;

  /**
   * The duration of this task (endTime-startTime).
   */
  private Long duration;

  /**
   * The list of errors that occurred in this task.
   */
  private JobLogMsgConnectionResult errors;

  /**
   * The list of warnings that occurred in this task.
   */
  private JobLogMsgConnectionResult warnings;

  /**
   * The number of warnings that occurred in this task.
   */
  private int numberOfWarnings;

  /**
   * The list of results from this task.
   */
  private List<TaskResult> result;

  public Task() {
  }

  public Task(String jobId, String jobType, TaskStatus status, Instant lastUpdate,
      List<TaskEvent> events, Instant startTime, Instant endTime, Long duration,
      JobLogMsgConnectionResult errors, JobLogMsgConnectionResult warnings, int numberOfWarnings,
      List<TaskResult> result) {
    this.jobId = jobId;
    this.jobType = jobType;
    this.status = status;
    this.lastUpdate = lastUpdate;
    this.events = events;
    this.startTime = startTime;
    this.endTime = endTime;
    this.duration = duration;
    this.errors = errors;
    this.warnings = warnings;
    this.numberOfWarnings = numberOfWarnings;
    this.result = result;
  }

  /**
   * The ID of the job the task belongs to.
   */
  public String getJobId() {
    return jobId;
  }

  public void setJobId(String jobId) {
    this.jobId = jobId;
  }

  /**
   * The type of the task
   */
  public String getJobType() {
    return jobType;
  }

  public void setJobType(String jobType) {
    this.jobType = jobType;
  }

  /**
   * The current status of the task.
   */
  public TaskStatus getStatus() {
    return status;
  }

  public void setStatus(TaskStatus status) {
    this.status = status;
  }

  /**
   * The time when this task was last updated.
   */
  public Instant getLastUpdate() {
    return lastUpdate;
  }

  public void setLastUpdate(Instant lastUpdate) {
    this.lastUpdate = lastUpdate;
  }

  /**
   * The status change events for this task.
   */
  public List<TaskEvent> getEvents() {
    return events;
  }

  public void setEvents(List<TaskEvent> events) {
    this.events = events;
  }

  /**
   * The time when this task started.
   */
  public Instant getStartTime() {
    return startTime;
  }

  public void setStartTime(Instant startTime) {
    this.startTime = startTime;
  }

  /**
   * The time when this task ended.
   */
  public Instant getEndTime() {
    return endTime;
  }

  public void setEndTime(Instant endTime) {
    this.endTime = endTime;
  }

  /**
   * The duration of this task (endTime-startTime).
   */
  public Long getDuration() {
    return duration;
  }

  public void setDuration(Long duration) {
    this.duration = duration;
  }

  /**
   * The list of errors that occurred in this task.
   */
  public JobLogMsgConnectionResult getErrors() {
    return errors;
  }

  public void setErrors(JobLogMsgConnectionResult errors) {
    this.errors = errors;
  }

  /**
   * The list of warnings that occurred in this task.
   */
  public JobLogMsgConnectionResult getWarnings() {
    return warnings;
  }

  public void setWarnings(JobLogMsgConnectionResult warnings) {
    this.warnings = warnings;
  }

  /**
   * The number of warnings that occurred in this task.
   */
  public int getNumberOfWarnings() {
    return numberOfWarnings;
  }

  public void setNumberOfWarnings(int numberOfWarnings) {
    this.numberOfWarnings = numberOfWarnings;
  }

  /**
   * The list of results from this task.
   */
  public List<TaskResult> getResult() {
    return result;
  }

  public void setResult(List<TaskResult> result) {
    this.result = result;
  }

  @Override
  public String toString() {
    return "Task{jobId='" + jobId + "', jobType='" + jobType + "', status='" + status + "', lastUpdate='" + lastUpdate + "', events='" + events + "', startTime='" + startTime + "', endTime='" + endTime + "', duration='" + duration + "', errors='" + errors + "', warnings='" + warnings + "', numberOfWarnings='" + numberOfWarnings + "', result='" + result + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Task that = (Task) o;
    return Objects.equals(jobId, that.jobId) &&
        Objects.equals(jobType, that.jobType) &&
        Objects.equals(status, that.status) &&
        Objects.equals(lastUpdate, that.lastUpdate) &&
        Objects.equals(events, that.events) &&
        Objects.equals(startTime, that.startTime) &&
        Objects.equals(endTime, that.endTime) &&
        Objects.equals(duration, that.duration) &&
        Objects.equals(errors, that.errors) &&
        Objects.equals(warnings, that.warnings) &&
        numberOfWarnings == that.numberOfWarnings &&
        Objects.equals(result, that.result);
  }

  @Override
  public int hashCode() {
    return Objects.hash(jobId, jobType, status, lastUpdate, events, startTime, endTime, duration, errors, warnings, numberOfWarnings, result);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the job the task belongs to.
     */
    private String jobId;

    /**
     * The type of the task
     */
    private String jobType;

    /**
     * The current status of the task.
     */
    private TaskStatus status;

    /**
     * The time when this task was last updated.
     */
    private Instant lastUpdate;

    /**
     * The status change events for this task.
     */
    private List<TaskEvent> events;

    /**
     * The time when this task started.
     */
    private Instant startTime;

    /**
     * The time when this task ended.
     */
    private Instant endTime;

    /**
     * The duration of this task (endTime-startTime).
     */
    private Long duration;

    /**
     * The list of errors that occurred in this task.
     */
    private JobLogMsgConnectionResult errors;

    /**
     * The list of warnings that occurred in this task.
     */
    private JobLogMsgConnectionResult warnings;

    /**
     * The number of warnings that occurred in this task.
     */
    private int numberOfWarnings;

    /**
     * The list of results from this task.
     */
    private List<TaskResult> result;

    public Task build() {
      Task result = new Task();
      result.jobId = this.jobId;
      result.jobType = this.jobType;
      result.status = this.status;
      result.lastUpdate = this.lastUpdate;
      result.events = this.events;
      result.startTime = this.startTime;
      result.endTime = this.endTime;
      result.duration = this.duration;
      result.errors = this.errors;
      result.warnings = this.warnings;
      result.numberOfWarnings = this.numberOfWarnings;
      result.result = this.result;
      return result;
    }

    /**
     * The ID of the job the task belongs to.
     */
    public Builder jobId(String jobId) {
      this.jobId = jobId;
      return this;
    }

    /**
     * The type of the task
     */
    public Builder jobType(String jobType) {
      this.jobType = jobType;
      return this;
    }

    /**
     * The current status of the task.
     */
    public Builder status(TaskStatus status) {
      this.status = status;
      return this;
    }

    /**
     * The time when this task was last updated.
     */
    public Builder lastUpdate(Instant lastUpdate) {
      this.lastUpdate = lastUpdate;
      return this;
    }

    /**
     * The status change events for this task.
     */
    public Builder events(List<TaskEvent> events) {
      this.events = events;
      return this;
    }

    /**
     * The time when this task started.
     */
    public Builder startTime(Instant startTime) {
      this.startTime = startTime;
      return this;
    }

    /**
     * The time when this task ended.
     */
    public Builder endTime(Instant endTime) {
      this.endTime = endTime;
      return this;
    }

    /**
     * The duration of this task (endTime-startTime).
     */
    public Builder duration(Long duration) {
      this.duration = duration;
      return this;
    }

    /**
     * The list of errors that occurred in this task.
     */
    public Builder errors(JobLogMsgConnectionResult errors) {
      this.errors = errors;
      return this;
    }

    /**
     * The list of warnings that occurred in this task.
     */
    public Builder warnings(JobLogMsgConnectionResult warnings) {
      this.warnings = warnings;
      return this;
    }

    /**
     * The number of warnings that occurred in this task.
     */
    public Builder numberOfWarnings(int numberOfWarnings) {
      this.numberOfWarnings = numberOfWarnings;
      return this;
    }

    /**
     * The list of results from this task.
     */
    public Builder result(List<TaskResult> result) {
      this.result = result;
      return this;
    }
  }
}
