package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class StartImportFlowInput {
  private String jobId;

  private String taskId;

  private String subtaskId;

  private ImportFlowOptions options;

  public StartImportFlowInput() {
  }

  public StartImportFlowInput(String jobId, String taskId, String subtaskId,
      ImportFlowOptions options) {
    this.jobId = jobId;
    this.taskId = taskId;
    this.subtaskId = subtaskId;
    this.options = options;
  }

  public String getJobId() {
    return jobId;
  }

  public void setJobId(String jobId) {
    this.jobId = jobId;
  }

  public String getTaskId() {
    return taskId;
  }

  public void setTaskId(String taskId) {
    this.taskId = taskId;
  }

  public String getSubtaskId() {
    return subtaskId;
  }

  public void setSubtaskId(String subtaskId) {
    this.subtaskId = subtaskId;
  }

  public ImportFlowOptions getOptions() {
    return options;
  }

  public void setOptions(ImportFlowOptions options) {
    this.options = options;
  }

  @Override
  public String toString() {
    return "StartImportFlowInput{jobId='" + jobId + "', taskId='" + taskId + "', subtaskId='" + subtaskId + "', options='" + options + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    StartImportFlowInput that = (StartImportFlowInput) o;
    return Objects.equals(jobId, that.jobId) &&
        Objects.equals(taskId, that.taskId) &&
        Objects.equals(subtaskId, that.subtaskId) &&
        Objects.equals(options, that.options);
  }

  @Override
  public int hashCode() {
    return Objects.hash(jobId, taskId, subtaskId, options);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String jobId;

    private String taskId;

    private String subtaskId;

    private ImportFlowOptions options;

    public StartImportFlowInput build() {
      StartImportFlowInput result = new StartImportFlowInput();
      result.jobId = this.jobId;
      result.taskId = this.taskId;
      result.subtaskId = this.subtaskId;
      result.options = this.options;
      return result;
    }

    public Builder jobId(String jobId) {
      this.jobId = jobId;
      return this;
    }

    public Builder taskId(String taskId) {
      this.taskId = taskId;
      return this;
    }

    public Builder subtaskId(String subtaskId) {
      this.subtaskId = subtaskId;
      return this;
    }

    public Builder options(ImportFlowOptions options) {
      this.options = options;
      return this;
    }
  }
}
