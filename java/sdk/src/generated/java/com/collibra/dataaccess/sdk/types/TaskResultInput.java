package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class TaskResultInput {
  private String objectType;

  private Integer added;

  private Integer updated;

  private Integer removed;

  private Integer failed;

  public TaskResultInput() {
  }

  public TaskResultInput(String objectType, Integer added, Integer updated, Integer removed,
      Integer failed) {
    this.objectType = objectType;
    this.added = added;
    this.updated = updated;
    this.removed = removed;
    this.failed = failed;
  }

  public String getObjectType() {
    return objectType;
  }

  public void setObjectType(String objectType) {
    this.objectType = objectType;
  }

  public Integer getAdded() {
    return added;
  }

  public void setAdded(Integer added) {
    this.added = added;
  }

  public Integer getUpdated() {
    return updated;
  }

  public void setUpdated(Integer updated) {
    this.updated = updated;
  }

  public Integer getRemoved() {
    return removed;
  }

  public void setRemoved(Integer removed) {
    this.removed = removed;
  }

  public Integer getFailed() {
    return failed;
  }

  public void setFailed(Integer failed) {
    this.failed = failed;
  }

  @Override
  public String toString() {
    return "TaskResultInput{objectType='" + objectType + "', added='" + added + "', updated='" + updated + "', removed='" + removed + "', failed='" + failed + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TaskResultInput that = (TaskResultInput) o;
    return Objects.equals(objectType, that.objectType) &&
        Objects.equals(added, that.added) &&
        Objects.equals(updated, that.updated) &&
        Objects.equals(removed, that.removed) &&
        Objects.equals(failed, that.failed);
  }

  @Override
  public int hashCode() {
    return Objects.hash(objectType, added, updated, removed, failed);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String objectType;

    private Integer added;

    private Integer updated;

    private Integer removed;

    private Integer failed;

    public TaskResultInput build() {
      TaskResultInput result = new TaskResultInput();
      result.objectType = this.objectType;
      result.added = this.added;
      result.updated = this.updated;
      result.removed = this.removed;
      result.failed = this.failed;
      return result;
    }

    public Builder objectType(String objectType) {
      this.objectType = objectType;
      return this;
    }

    public Builder added(Integer added) {
      this.added = added;
      return this;
    }

    public Builder updated(Integer updated) {
      this.updated = updated;
      return this;
    }

    public Builder removed(Integer removed) {
      this.removed = removed;
      return this;
    }

    public Builder failed(Integer failed) {
      this.failed = failed;
      return this;
    }
  }
}
