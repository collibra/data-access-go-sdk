package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents a status change of a task.
 */
@Generated
public class TaskEvent {
  /**
   * The time at which the status was changed.
   */
  private Instant timestamp;

  /**
   * The new status of the task.
   */
  private TaskStatus status;

  public TaskEvent() {
  }

  public TaskEvent(Instant timestamp, TaskStatus status) {
    this.timestamp = timestamp;
    this.status = status;
  }

  /**
   * The time at which the status was changed.
   */
  public Instant getTimestamp() {
    return timestamp;
  }

  public void setTimestamp(Instant timestamp) {
    this.timestamp = timestamp;
  }

  /**
   * The new status of the task.
   */
  public TaskStatus getStatus() {
    return status;
  }

  public void setStatus(TaskStatus status) {
    this.status = status;
  }

  @Override
  public String toString() {
    return "TaskEvent{timestamp='" + timestamp + "', status='" + status + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TaskEvent that = (TaskEvent) o;
    return Objects.equals(timestamp, that.timestamp) &&
        Objects.equals(status, that.status);
  }

  @Override
  public int hashCode() {
    return Objects.hash(timestamp, status);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The time at which the status was changed.
     */
    private Instant timestamp;

    /**
     * The new status of the task.
     */
    private TaskStatus status;

    public TaskEvent build() {
      TaskEvent result = new TaskEvent();
      result.timestamp = this.timestamp;
      result.status = this.status;
      return result;
    }

    /**
     * The time at which the status was changed.
     */
    public Builder timestamp(Instant timestamp) {
      this.timestamp = timestamp;
      return this;
    }

    /**
     * The new status of the task.
     */
    public Builder status(TaskStatus status) {
      this.status = status;
      return this;
    }
  }
}
