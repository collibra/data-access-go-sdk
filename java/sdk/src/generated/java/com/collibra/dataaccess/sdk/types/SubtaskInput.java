package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
public class SubtaskInput {
  private String jobId;

  private String jobType;

  private String subtaskId;

  private String dataSourceId;

  private SubtaskStatus status;

  private Instant eventTime;

  private Integer receivedDate;

  public SubtaskInput() {
  }

  public SubtaskInput(String jobId, String jobType, String subtaskId, String dataSourceId,
      SubtaskStatus status, Instant eventTime, Integer receivedDate) {
    this.jobId = jobId;
    this.jobType = jobType;
    this.subtaskId = subtaskId;
    this.dataSourceId = dataSourceId;
    this.status = status;
    this.eventTime = eventTime;
    this.receivedDate = receivedDate;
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

  public String getSubtaskId() {
    return subtaskId;
  }

  public void setSubtaskId(String subtaskId) {
    this.subtaskId = subtaskId;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public SubtaskStatus getStatus() {
    return status;
  }

  public void setStatus(SubtaskStatus status) {
    this.status = status;
  }

  public Instant getEventTime() {
    return eventTime;
  }

  public void setEventTime(Instant eventTime) {
    this.eventTime = eventTime;
  }

  public Integer getReceivedDate() {
    return receivedDate;
  }

  public void setReceivedDate(Integer receivedDate) {
    this.receivedDate = receivedDate;
  }

  @Override
  public String toString() {
    return "SubtaskInput{jobId='" + jobId + "', jobType='" + jobType + "', subtaskId='" + subtaskId + "', dataSourceId='" + dataSourceId + "', status='" + status + "', eventTime='" + eventTime + "', receivedDate='" + receivedDate + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SubtaskInput that = (SubtaskInput) o;
    return Objects.equals(jobId, that.jobId) &&
        Objects.equals(jobType, that.jobType) &&
        Objects.equals(subtaskId, that.subtaskId) &&
        Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(status, that.status) &&
        Objects.equals(eventTime, that.eventTime) &&
        Objects.equals(receivedDate, that.receivedDate);
  }

  @Override
  public int hashCode() {
    return Objects.hash(jobId, jobType, subtaskId, dataSourceId, status, eventTime, receivedDate);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String jobId;

    private String jobType;

    private String subtaskId;

    private String dataSourceId;

    private SubtaskStatus status;

    private Instant eventTime;

    private Integer receivedDate;

    public SubtaskInput build() {
      SubtaskInput result = new SubtaskInput();
      result.jobId = this.jobId;
      result.jobType = this.jobType;
      result.subtaskId = this.subtaskId;
      result.dataSourceId = this.dataSourceId;
      result.status = this.status;
      result.eventTime = this.eventTime;
      result.receivedDate = this.receivedDate;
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

    public Builder subtaskId(String subtaskId) {
      this.subtaskId = subtaskId;
      return this;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder status(SubtaskStatus status) {
      this.status = status;
      return this;
    }

    public Builder eventTime(Instant eventTime) {
      this.eventTime = eventTime;
      return this;
    }

    public Builder receivedDate(Integer receivedDate) {
      this.receivedDate = receivedDate;
      return this;
    }
  }
}
