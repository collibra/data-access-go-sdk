package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents a single comment.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class Comment implements CommentResult {
  /**
   * The unique identifier of the comment.
   */
  private String id;

  /**
   * The ID of the entity this comment is linked to.
   */
  private String entityId;

  /**
   * The type of entity this comment is linked to.
   */
  private EntityType entityType;

  /**
   * The user that created the comment.
   */
  private User createdBy;

  /**
   * The time this comment was created.
   */
  private Instant createdAt;

  /**
   * The time this comment was last modified.
   */
  private Instant modifiedAt;

  private List<ApplicationPermission> currentPermissions;

  /**
   * An optional unique identifier of the thread (parent comment) this comment is part of.
   */
  private String threadId;

  /**
   * The message of the comment. These can be typed to support normal user comments, but also structured comments for specific functionalities.
   */
  private MessageValue message;

  /**
   * The list of comments in the thread (children of this comment).
   */
  private CommentConnectionResult thread;

  public Comment() {
  }

  public Comment(String id, String entityId, EntityType entityType, User createdBy,
      Instant createdAt, Instant modifiedAt, List<ApplicationPermission> currentPermissions,
      String threadId, MessageValue message, CommentConnectionResult thread) {
    this.id = id;
    this.entityId = entityId;
    this.entityType = entityType;
    this.createdBy = createdBy;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.currentPermissions = currentPermissions;
    this.threadId = threadId;
    this.message = message;
    this.thread = thread;
  }

  /**
   * The unique identifier of the comment.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The ID of the entity this comment is linked to.
   */
  public String getEntityId() {
    return entityId;
  }

  public void setEntityId(String entityId) {
    this.entityId = entityId;
  }

  /**
   * The type of entity this comment is linked to.
   */
  public EntityType getEntityType() {
    return entityType;
  }

  public void setEntityType(EntityType entityType) {
    this.entityType = entityType;
  }

  /**
   * The user that created the comment.
   */
  public User getCreatedBy() {
    return createdBy;
  }

  public void setCreatedBy(User createdBy) {
    this.createdBy = createdBy;
  }

  /**
   * The time this comment was created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * The time this comment was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  public List<ApplicationPermission> getCurrentPermissions() {
    return currentPermissions;
  }

  public void setCurrentPermissions(List<ApplicationPermission> currentPermissions) {
    this.currentPermissions = currentPermissions;
  }

  /**
   * An optional unique identifier of the thread (parent comment) this comment is part of.
   */
  public String getThreadId() {
    return threadId;
  }

  public void setThreadId(String threadId) {
    this.threadId = threadId;
  }

  /**
   * The message of the comment. These can be typed to support normal user comments, but also structured comments for specific functionalities.
   */
  public MessageValue getMessage() {
    return message;
  }

  public void setMessage(MessageValue message) {
    this.message = message;
  }

  /**
   * The list of comments in the thread (children of this comment).
   */
  public CommentConnectionResult getThread() {
    return thread;
  }

  public void setThread(CommentConnectionResult thread) {
    this.thread = thread;
  }

  @Override
  public String toString() {
    return "Comment{id='" + id + "', entityId='" + entityId + "', entityType='" + entityType + "', createdBy='" + createdBy + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', currentPermissions='" + currentPermissions + "', threadId='" + threadId + "', message='" + message + "', thread='" + thread + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Comment that = (Comment) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(entityId, that.entityId) &&
        Objects.equals(entityType, that.entityType) &&
        Objects.equals(createdBy, that.createdBy) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(currentPermissions, that.currentPermissions) &&
        Objects.equals(threadId, that.threadId) &&
        Objects.equals(message, that.message) &&
        Objects.equals(thread, that.thread);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, entityId, entityType, createdBy, createdAt, modifiedAt, currentPermissions, threadId, message, thread);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The unique identifier of the comment.
     */
    private String id;

    /**
     * The ID of the entity this comment is linked to.
     */
    private String entityId;

    /**
     * The type of entity this comment is linked to.
     */
    private EntityType entityType;

    /**
     * The user that created the comment.
     */
    private User createdBy;

    /**
     * The time this comment was created.
     */
    private Instant createdAt;

    /**
     * The time this comment was last modified.
     */
    private Instant modifiedAt;

    private List<ApplicationPermission> currentPermissions;

    /**
     * An optional unique identifier of the thread (parent comment) this comment is part of.
     */
    private String threadId;

    /**
     * The message of the comment. These can be typed to support normal user comments, but also structured comments for specific functionalities.
     */
    private MessageValue message;

    /**
     * The list of comments in the thread (children of this comment).
     */
    private CommentConnectionResult thread;

    public Comment build() {
      Comment result = new Comment();
      result.id = this.id;
      result.entityId = this.entityId;
      result.entityType = this.entityType;
      result.createdBy = this.createdBy;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.currentPermissions = this.currentPermissions;
      result.threadId = this.threadId;
      result.message = this.message;
      result.thread = this.thread;
      return result;
    }

    /**
     * The unique identifier of the comment.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The ID of the entity this comment is linked to.
     */
    public Builder entityId(String entityId) {
      this.entityId = entityId;
      return this;
    }

    /**
     * The type of entity this comment is linked to.
     */
    public Builder entityType(EntityType entityType) {
      this.entityType = entityType;
      return this;
    }

    /**
     * The user that created the comment.
     */
    public Builder createdBy(User createdBy) {
      this.createdBy = createdBy;
      return this;
    }

    /**
     * The time this comment was created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * The time this comment was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    public Builder currentPermissions(List<ApplicationPermission> currentPermissions) {
      this.currentPermissions = currentPermissions;
      return this;
    }

    /**
     * An optional unique identifier of the thread (parent comment) this comment is part of.
     */
    public Builder threadId(String threadId) {
      this.threadId = threadId;
      return this;
    }

    /**
     * The message of the comment. These can be typed to support normal user comments, but also structured comments for specific functionalities.
     */
    public Builder message(MessageValue message) {
      this.message = message;
      return this;
    }

    /**
     * The list of comments in the thread (children of this comment).
     */
    public Builder thread(CommentConnectionResult thread) {
      this.thread = thread;
      return this;
    }
  }
}
