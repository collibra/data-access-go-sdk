package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Represents a subtask of a task.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class Subtask implements SubtaskReturnResult {
  private String jobId;

  private String jobType;

  private String subtaskId;

  private SubtaskStatus status;

  private Instant lastUpdate;

  private SubtaskResult result;

  private List<String> errors;

  private boolean isStreaming;

  private UUID flowId;

  private Boolean ingestionFinished;

  private Boolean flowClosed;

  private int flowCommandsAdded;

  private int flowCommandsUpdated;

  private int flowCommandsRemoved;

  public Subtask() {
  }

  public Subtask(String jobId, String jobType, String subtaskId, SubtaskStatus status,
      Instant lastUpdate, SubtaskResult result, List<String> errors, boolean isStreaming,
      UUID flowId, Boolean ingestionFinished, Boolean flowClosed, int flowCommandsAdded,
      int flowCommandsUpdated, int flowCommandsRemoved) {
    this.jobId = jobId;
    this.jobType = jobType;
    this.subtaskId = subtaskId;
    this.status = status;
    this.lastUpdate = lastUpdate;
    this.result = result;
    this.errors = errors;
    this.isStreaming = isStreaming;
    this.flowId = flowId;
    this.ingestionFinished = ingestionFinished;
    this.flowClosed = flowClosed;
    this.flowCommandsAdded = flowCommandsAdded;
    this.flowCommandsUpdated = flowCommandsUpdated;
    this.flowCommandsRemoved = flowCommandsRemoved;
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

  public SubtaskStatus getStatus() {
    return status;
  }

  public void setStatus(SubtaskStatus status) {
    this.status = status;
  }

  public Instant getLastUpdate() {
    return lastUpdate;
  }

  public void setLastUpdate(Instant lastUpdate) {
    this.lastUpdate = lastUpdate;
  }

  public SubtaskResult getResult() {
    return result;
  }

  public void setResult(SubtaskResult result) {
    this.result = result;
  }

  public List<String> getErrors() {
    return errors;
  }

  public void setErrors(List<String> errors) {
    this.errors = errors;
  }

  public boolean getIsStreaming() {
    return isStreaming;
  }

  public void setIsStreaming(boolean isStreaming) {
    this.isStreaming = isStreaming;
  }

  public UUID getFlowId() {
    return flowId;
  }

  public void setFlowId(UUID flowId) {
    this.flowId = flowId;
  }

  public Boolean getIngestionFinished() {
    return ingestionFinished;
  }

  public void setIngestionFinished(Boolean ingestionFinished) {
    this.ingestionFinished = ingestionFinished;
  }

  public Boolean getFlowClosed() {
    return flowClosed;
  }

  public void setFlowClosed(Boolean flowClosed) {
    this.flowClosed = flowClosed;
  }

  public int getFlowCommandsAdded() {
    return flowCommandsAdded;
  }

  public void setFlowCommandsAdded(int flowCommandsAdded) {
    this.flowCommandsAdded = flowCommandsAdded;
  }

  public int getFlowCommandsUpdated() {
    return flowCommandsUpdated;
  }

  public void setFlowCommandsUpdated(int flowCommandsUpdated) {
    this.flowCommandsUpdated = flowCommandsUpdated;
  }

  public int getFlowCommandsRemoved() {
    return flowCommandsRemoved;
  }

  public void setFlowCommandsRemoved(int flowCommandsRemoved) {
    this.flowCommandsRemoved = flowCommandsRemoved;
  }

  @Override
  public String toString() {
    return "Subtask{jobId='" + jobId + "', jobType='" + jobType + "', subtaskId='" + subtaskId + "', status='" + status + "', lastUpdate='" + lastUpdate + "', result='" + result + "', errors='" + errors + "', isStreaming='" + isStreaming + "', flowId='" + flowId + "', ingestionFinished='" + ingestionFinished + "', flowClosed='" + flowClosed + "', flowCommandsAdded='" + flowCommandsAdded + "', flowCommandsUpdated='" + flowCommandsUpdated + "', flowCommandsRemoved='" + flowCommandsRemoved + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Subtask that = (Subtask) o;
    return Objects.equals(jobId, that.jobId) &&
        Objects.equals(jobType, that.jobType) &&
        Objects.equals(subtaskId, that.subtaskId) &&
        Objects.equals(status, that.status) &&
        Objects.equals(lastUpdate, that.lastUpdate) &&
        Objects.equals(result, that.result) &&
        Objects.equals(errors, that.errors) &&
        isStreaming == that.isStreaming &&
        Objects.equals(flowId, that.flowId) &&
        Objects.equals(ingestionFinished, that.ingestionFinished) &&
        Objects.equals(flowClosed, that.flowClosed) &&
        flowCommandsAdded == that.flowCommandsAdded &&
        flowCommandsUpdated == that.flowCommandsUpdated &&
        flowCommandsRemoved == that.flowCommandsRemoved;
  }

  @Override
  public int hashCode() {
    return Objects.hash(jobId, jobType, subtaskId, status, lastUpdate, result, errors, isStreaming, flowId, ingestionFinished, flowClosed, flowCommandsAdded, flowCommandsUpdated, flowCommandsRemoved);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String jobId;

    private String jobType;

    private String subtaskId;

    private SubtaskStatus status;

    private Instant lastUpdate;

    private SubtaskResult result;

    private List<String> errors;

    private boolean isStreaming;

    private UUID flowId;

    private Boolean ingestionFinished;

    private Boolean flowClosed;

    private int flowCommandsAdded;

    private int flowCommandsUpdated;

    private int flowCommandsRemoved;

    public Subtask build() {
      Subtask result = new Subtask();
      result.jobId = this.jobId;
      result.jobType = this.jobType;
      result.subtaskId = this.subtaskId;
      result.status = this.status;
      result.lastUpdate = this.lastUpdate;
      result.result = this.result;
      result.errors = this.errors;
      result.isStreaming = this.isStreaming;
      result.flowId = this.flowId;
      result.ingestionFinished = this.ingestionFinished;
      result.flowClosed = this.flowClosed;
      result.flowCommandsAdded = this.flowCommandsAdded;
      result.flowCommandsUpdated = this.flowCommandsUpdated;
      result.flowCommandsRemoved = this.flowCommandsRemoved;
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

    public Builder status(SubtaskStatus status) {
      this.status = status;
      return this;
    }

    public Builder lastUpdate(Instant lastUpdate) {
      this.lastUpdate = lastUpdate;
      return this;
    }

    public Builder result(SubtaskResult result) {
      this.result = result;
      return this;
    }

    public Builder errors(List<String> errors) {
      this.errors = errors;
      return this;
    }

    public Builder isStreaming(boolean isStreaming) {
      this.isStreaming = isStreaming;
      return this;
    }

    public Builder flowId(UUID flowId) {
      this.flowId = flowId;
      return this;
    }

    public Builder ingestionFinished(Boolean ingestionFinished) {
      this.ingestionFinished = ingestionFinished;
      return this;
    }

    public Builder flowClosed(Boolean flowClosed) {
      this.flowClosed = flowClosed;
      return this;
    }

    public Builder flowCommandsAdded(int flowCommandsAdded) {
      this.flowCommandsAdded = flowCommandsAdded;
      return this;
    }

    public Builder flowCommandsUpdated(int flowCommandsUpdated) {
      this.flowCommandsUpdated = flowCommandsUpdated;
      return this;
    }

    public Builder flowCommandsRemoved(int flowCommandsRemoved) {
      this.flowCommandsRemoved = flowCommandsRemoved;
      return this;
    }
  }
}
