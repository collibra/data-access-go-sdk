package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

@Generated
public class TaskEventInput {
  private String jobId;

  private String jobType;

  private String dataSourceId;

  private TaskStatus status;

  private Instant eventTime;

  private List<String> errors;

  private List<String> warnings;

  private List<TaskResultInput> result;

  public TaskEventInput() {
  }

  public TaskEventInput(String jobId, String jobType, String dataSourceId, TaskStatus status,
      Instant eventTime, List<String> errors, List<String> warnings, List<TaskResultInput> result) {
    this.jobId = jobId;
    this.jobType = jobType;
    this.dataSourceId = dataSourceId;
    this.status = status;
    this.eventTime = eventTime;
    this.errors = errors;
    this.warnings = warnings;
    this.result = result;
  }

  public String getJobId() {
    return jobId;
  }

  public void setJobId(String jobId) {
    this.jobId = jobId;
  }

  public String getJobType() {
    return jobType;
  }

  public void setJobType(String jobType) {
    this.jobType = jobType;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public TaskStatus getStatus() {
    return status;
  }

  public void setStatus(TaskStatus status) {
    this.status = status;
  }

  public Instant getEventTime() {
    return eventTime;
  }

  public void setEventTime(Instant eventTime) {
    this.eventTime = eventTime;
  }

  public List<String> getErrors() {
    return errors;
  }

  public void setErrors(List<String> errors) {
    this.errors = errors;
  }

  public List<String> getWarnings() {
    return warnings;
  }

  public void setWarnings(List<String> warnings) {
    this.warnings = warnings;
  }

  public List<TaskResultInput> getResult() {
    return result;
  }

  public void setResult(List<TaskResultInput> result) {
    this.result = result;
  }

  @Override
  public String toString() {
    return "TaskEventInput{jobId='" + jobId + "', jobType='" + jobType + "', dataSourceId='" + dataSourceId + "', status='" + status + "', eventTime='" + eventTime + "', errors='" + errors + "', warnings='" + warnings + "', result='" + result + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TaskEventInput that = (TaskEventInput) o;
    return Objects.equals(jobId, that.jobId) &&
        Objects.equals(jobType, that.jobType) &&
        Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(status, that.status) &&
        Objects.equals(eventTime, that.eventTime) &&
        Objects.equals(errors, that.errors) &&
        Objects.equals(warnings, that.warnings) &&
        Objects.equals(result, that.result);
  }

  @Override
  public int hashCode() {
    return Objects.hash(jobId, jobType, dataSourceId, status, eventTime, errors, warnings, result);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String jobId;

    private String jobType;

    private String dataSourceId;

    private TaskStatus status;

    private Instant eventTime;

    private List<String> errors;

    private List<String> warnings;

    private List<TaskResultInput> result;

    public TaskEventInput build() {
      TaskEventInput result = new TaskEventInput();
      result.jobId = this.jobId;
      result.jobType = this.jobType;
      result.dataSourceId = this.dataSourceId;
      result.status = this.status;
      result.eventTime = this.eventTime;
      result.errors = this.errors;
      result.warnings = this.warnings;
      result.result = this.result;
      return result;
    }

    public Builder jobId(String jobId) {
      this.jobId = jobId;
      return this;
    }

    public Builder jobType(String jobType) {
      this.jobType = jobType;
      return this;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder status(TaskStatus status) {
      this.status = status;
      return this;
    }

    public Builder eventTime(Instant eventTime) {
      this.eventTime = eventTime;
      return this;
    }

    public Builder errors(List<String> errors) {
      this.errors = errors;
      return this;
    }

    public Builder warnings(List<String> warnings) {
      this.warnings = warnings;
      return this;
    }

    public Builder result(List<TaskResultInput> result) {
      this.result = result;
      return this;
    }
  }
}
