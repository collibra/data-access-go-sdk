package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Filter for DataSource.jobs. Unlike JobsFilter, the data source is implied by the parent object and not client-settable.
 */
@Generated
public class JobsFilterInput {
  /**
   * Limit to jobs that ran any of the given task types, using the same codes as Task.jobType (DS, IS, DA, DAF, DU, RP, TAG).
   */
  private List<String> taskTypes;

  public JobsFilterInput() {
  }

  public JobsFilterInput(List<String> taskTypes) {
    this.taskTypes = taskTypes;
  }

  /**
   * Limit to jobs that ran any of the given task types, using the same codes as Task.jobType (DS, IS, DA, DAF, DU, RP, TAG).
   */
  public List<String> getTaskTypes() {
    return taskTypes;
  }

  public void setTaskTypes(List<String> taskTypes) {
    this.taskTypes = taskTypes;
  }

  @Override
  public String toString() {
    return "JobsFilterInput{taskTypes='" + taskTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    JobsFilterInput that = (JobsFilterInput) o;
    return Objects.equals(taskTypes, that.taskTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(taskTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Limit to jobs that ran any of the given task types, using the same codes as Task.jobType (DS, IS, DA, DAF, DU, RP, TAG).
     */
    private List<String> taskTypes;

    public JobsFilterInput build() {
      JobsFilterInput result = new JobsFilterInput();
      result.taskTypes = this.taskTypes;
      return result;
    }

    /**
     * Limit to jobs that ran any of the given task types, using the same codes as Task.jobType (DS, IS, DA, DAF, DU, RP, TAG).
     */
    public Builder taskTypes(List<String> taskTypes) {
      this.taskTypes = taskTypes;
      return this;
    }
  }
}
