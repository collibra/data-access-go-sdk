package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class EndOfTargetsSyncInput {
  private List<String> jobIds;

  public EndOfTargetsSyncInput() {
  }

  public EndOfTargetsSyncInput(List<String> jobIds) {
    this.jobIds = jobIds;
  }

  public List<String> getJobIds() {
    return jobIds;
  }

  public void setJobIds(List<String> jobIds) {
    this.jobIds = jobIds;
  }

  @Override
  public String toString() {
    return "EndOfTargetsSyncInput{jobIds='" + jobIds + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EndOfTargetsSyncInput that = (EndOfTargetsSyncInput) o;
    return Objects.equals(jobIds, that.jobIds);
  }

  @Override
  public int hashCode() {
    return Objects.hash(jobIds);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> jobIds;

    public EndOfTargetsSyncInput build() {
      EndOfTargetsSyncInput result = new EndOfTargetsSyncInput();
      result.jobIds = this.jobIds;
      return result;
    }

    public Builder jobIds(List<String> jobIds) {
      this.jobIds = jobIds;
      return this;
    }
  }
}
