package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object for creating comments.
 */
@Generated
public class CommentInput {
  /**
   * The ID of the entity this comment should be on.
   */
  private String entityId;

  /**
   * The type of the entity this comment should be on.
   */
  private EntityType entityType;

  /**
   * The optional parent comment ID to respond in a thread.
   */
  private String threadId;

  /**
   * The string message.
   */
  private String message;

  public CommentInput() {
  }

  public CommentInput(String entityId, EntityType entityType, String threadId, String message) {
    this.entityId = entityId;
    this.entityType = entityType;
    this.threadId = threadId;
    this.message = message;
  }

  /**
   * The ID of the entity this comment should be on.
   */
  public String getEntityId() {
    return entityId;
  }

  public void setEntityId(String entityId) {
    this.entityId = entityId;
  }

  /**
   * The type of the entity this comment should be on.
   */
  public EntityType getEntityType() {
    return entityType;
  }

  public void setEntityType(EntityType entityType) {
    this.entityType = entityType;
  }

  /**
   * The optional parent comment ID to respond in a thread.
   */
  public String getThreadId() {
    return threadId;
  }

  public void setThreadId(String threadId) {
    this.threadId = threadId;
  }

  /**
   * The string message.
   */
  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }

  @Override
  public String toString() {
    return "CommentInput{entityId='" + entityId + "', entityType='" + entityType + "', threadId='" + threadId + "', message='" + message + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CommentInput that = (CommentInput) o;
    return Objects.equals(entityId, that.entityId) &&
        Objects.equals(entityType, that.entityType) &&
        Objects.equals(threadId, that.threadId) &&
        Objects.equals(message, that.message);
  }

  @Override
  public int hashCode() {
    return Objects.hash(entityId, entityType, threadId, message);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the entity this comment should be on.
     */
    private String entityId;

    /**
     * The type of the entity this comment should be on.
     */
    private EntityType entityType;

    /**
     * The optional parent comment ID to respond in a thread.
     */
    private String threadId;

    /**
     * The string message.
     */
    private String message;

    public CommentInput build() {
      CommentInput result = new CommentInput();
      result.entityId = this.entityId;
      result.entityType = this.entityType;
      result.threadId = this.threadId;
      result.message = this.message;
      return result;
    }

    /**
     * The ID of the entity this comment should be on.
     */
    public Builder entityId(String entityId) {
      this.entityId = entityId;
      return this;
    }

    /**
     * The type of the entity this comment should be on.
     */
    public Builder entityType(EntityType entityType) {
      this.entityType = entityType;
      return this;
    }

    /**
     * The optional parent comment ID to respond in a thread.
     */
    public Builder threadId(String threadId) {
      this.threadId = threadId;
      return this;
    }

    /**
     * The string message.
     */
    public Builder message(String message) {
      this.message = message;
      return this;
    }
  }
}
