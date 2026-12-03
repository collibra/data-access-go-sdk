package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Describes the result of a task by describing how many entities were added, updated and removed.
 */
@Generated
public class TaskResult {
  /**
   * The type of object that we are counting.
   */
  private String objectType;

  /**
   * How many objects of this type were added.
   */
  private int added;

  /**
   * How many objects of this type were updated.
   */
  private int updated;

  /**
   * How many objects of this type were removed.
   */
  private int removed;

  public TaskResult() {
  }

  public TaskResult(String objectType, int added, int updated, int removed) {
    this.objectType = objectType;
    this.added = added;
    this.updated = updated;
    this.removed = removed;
  }

  /**
   * The type of object that we are counting.
   */
  public String getObjectType() {
    return objectType;
  }

  public void setObjectType(String objectType) {
    this.objectType = objectType;
  }

  /**
   * How many objects of this type were added.
   */
  public int getAdded() {
    return added;
  }

  public void setAdded(int added) {
    this.added = added;
  }

  /**
   * How many objects of this type were updated.
   */
  public int getUpdated() {
    return updated;
  }

  public void setUpdated(int updated) {
    this.updated = updated;
  }

  /**
   * How many objects of this type were removed.
   */
  public int getRemoved() {
    return removed;
  }

  public void setRemoved(int removed) {
    this.removed = removed;
  }

  @Override
  public String toString() {
    return "TaskResult{objectType='" + objectType + "', added='" + added + "', updated='" + updated + "', removed='" + removed + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TaskResult that = (TaskResult) o;
    return Objects.equals(objectType, that.objectType) &&
        added == that.added &&
        updated == that.updated &&
        removed == that.removed;
  }

  @Override
  public int hashCode() {
    return Objects.hash(objectType, added, updated, removed);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The type of object that we are counting.
     */
    private String objectType;

    /**
     * How many objects of this type were added.
     */
    private int added;

    /**
     * How many objects of this type were updated.
     */
    private int updated;

    /**
     * How many objects of this type were removed.
     */
    private int removed;

    public TaskResult build() {
      TaskResult result = new TaskResult();
      result.objectType = this.objectType;
      result.added = this.added;
      result.updated = this.updated;
      result.removed = this.removed;
      return result;
    }

    /**
     * The type of object that we are counting.
     */
    public Builder objectType(String objectType) {
      this.objectType = objectType;
      return this;
    }

    /**
     * How many objects of this type were added.
     */
    public Builder added(int added) {
      this.added = added;
      return this;
    }

    /**
     * How many objects of this type were updated.
     */
    public Builder updated(int updated) {
      this.updated = updated;
      return this;
    }

    /**
     * How many objects of this type were removed.
     */
    public Builder removed(int removed) {
      this.removed = removed;
      return this;
    }
  }
}
