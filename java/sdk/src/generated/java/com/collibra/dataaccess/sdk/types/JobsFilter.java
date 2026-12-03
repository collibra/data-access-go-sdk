package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class JobsFilter {
  private String dataSource;

  /**
   * Limit to jobs that ran any of the given task types, using the same codes as Task.jobType (DS, IS, DA, DAF, DU, RP, TAG).
   */
  private List<String> taskTypes;

  public JobsFilter() {
  }

  public JobsFilter(String dataSource, List<String> taskTypes) {
    this.dataSource = dataSource;
    this.taskTypes = taskTypes;
  }

  public String getDataSource() {
    return dataSource;
  }

  public void setDataSource(String dataSource) {
    this.dataSource = dataSource;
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
    return "JobsFilter{dataSource='" + dataSource + "', taskTypes='" + taskTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    JobsFilter that = (JobsFilter) o;
    return Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(taskTypes, that.taskTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSource, taskTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSource;

    /**
     * Limit to jobs that ran any of the given task types, using the same codes as Task.jobType (DS, IS, DA, DAF, DU, RP, TAG).
     */
    private List<String> taskTypes;

    public JobsFilter build() {
      JobsFilter result = new JobsFilter();
      result.dataSource = this.dataSource;
      result.taskTypes = this.taskTypes;
      return result;
    }

    public Builder dataSource(String dataSource) {
      this.dataSource = dataSource;
      return this;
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
