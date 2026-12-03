package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

@Generated
public class JobInput {
  private String dataSourceId;

  private Instant eventTime;

  private JobStatus status;

  private List<String> errors;

  private UUID edgeJobId;

  public JobInput() {
  }

  public JobInput(String dataSourceId, Instant eventTime, JobStatus status, List<String> errors,
      UUID edgeJobId) {
    this.dataSourceId = dataSourceId;
    this.eventTime = eventTime;
    this.status = status;
    this.errors = errors;
    this.edgeJobId = edgeJobId;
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

  public JobStatus getStatus() {
    return status;
  }

  public void setStatus(JobStatus status) {
    this.status = status;
  }

  public List<String> getErrors() {
    return errors;
  }

  public void setErrors(List<String> errors) {
    this.errors = errors;
  }

  public UUID getEdgeJobId() {
    return edgeJobId;
  }

  public void setEdgeJobId(UUID edgeJobId) {
    this.edgeJobId = edgeJobId;
  }

  @Override
  public String toString() {
    return "JobInput{dataSourceId='" + dataSourceId + "', eventTime='" + eventTime + "', status='" + status + "', errors='" + errors + "', edgeJobId='" + edgeJobId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    JobInput that = (JobInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(eventTime, that.eventTime) &&
        Objects.equals(status, that.status) &&
        Objects.equals(errors, that.errors) &&
        Objects.equals(edgeJobId, that.edgeJobId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, eventTime, status, errors, edgeJobId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private Instant eventTime;

    private JobStatus status;

    private List<String> errors;

    private UUID edgeJobId;

    public JobInput build() {
      JobInput result = new JobInput();
      result.dataSourceId = this.dataSourceId;
      result.eventTime = this.eventTime;
      result.status = this.status;
      result.errors = this.errors;
      result.edgeJobId = this.edgeJobId;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder eventTime(Instant eventTime) {
      this.eventTime = eventTime;
      return this;
    }

    public Builder status(JobStatus status) {
      this.status = status;
      return this;
    }

    public Builder errors(List<String> errors) {
      this.errors = errors;
      return this;
    }

    public Builder edgeJobId(UUID edgeJobId) {
      this.edgeJobId = edgeJobId;
      return this;
    }
  }
}
