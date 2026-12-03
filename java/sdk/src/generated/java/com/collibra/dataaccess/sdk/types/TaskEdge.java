package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The edge type for [TaskConnection]({{Types.TaskConnection}})
 */
@Generated
public class TaskEdge {
  /**
   * The actual task.
   */
  private Task node;

  /**
   * The cursor of this item for pagination.
   */
  private String cursor;

  public TaskEdge() {
  }

  public TaskEdge(Task node, String cursor) {
    this.node = node;
    this.cursor = cursor;
  }

  /**
   * The actual task.
   */
  public Task getNode() {
    return node;
  }

  public void setNode(Task node) {
    this.node = node;
  }

  /**
   * The cursor of this item for pagination.
   */
  public String getCursor() {
    return cursor;
  }

  public void setCursor(String cursor) {
    this.cursor = cursor;
  }

  @Override
  public String toString() {
    return "TaskEdge{node='" + node + "', cursor='" + cursor + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TaskEdge that = (TaskEdge) o;
    return Objects.equals(node, that.node) &&
        Objects.equals(cursor, that.cursor);
  }

  @Override
  public int hashCode() {
    return Objects.hash(node, cursor);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The actual task.
     */
    private Task node;

    /**
     * The cursor of this item for pagination.
     */
    private String cursor;

    public TaskEdge build() {
      TaskEdge result = new TaskEdge();
      result.node = this.node;
      result.cursor = this.cursor;
      return result;
    }

    /**
     * The actual task.
     */
    public Builder node(Task node) {
      this.node = node;
      return this;
    }

    /**
     * The cursor of this item for pagination.
     */
    public Builder cursor(String cursor) {
      this.cursor = cursor;
      return this;
    }
  }
}
