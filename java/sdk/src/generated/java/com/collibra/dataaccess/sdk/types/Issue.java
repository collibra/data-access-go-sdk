package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents an issue in Collibra Data Access. An issue can be created by the system when a potential problem is detected.
 */
@Generated
public class Issue {
  /**
   * The entity object on which the issue occurs.
   */
  private IssueEntity entity;

  /**
   * The ID of the entity on which the issue occurs.
   */
  private String entityId;

  /**
   * The type of the entity on which the issue occurs.
   */
  private EntityType entityType;

  /**
   * The type of issue.
   */
  private IssueType issueType;

  /**
   * The severity level of the issue.
   */
  private IssueLevel issueLevel;

  /**
   * The message describing the issue.
   */
  private String message;

  /**
   * The categorised error behind this issue, when the agent provided one. Prefer this over message when present; it carries the category, hint, affected resource and missing permissions.
   */
  private StructuredError structuredError;

  /**
   * The time at which the issue was initially raised.
   */
  private Instant createdAt;

  /**
   * The list of additional entities the issue may be linked to.
   */
  private List<IssueOtherEntity> otherEntities;

  /**
   * The type of an optional additional entity the issue may be linked to.
   */
  private EntityType otherEntityType;

  /**
   * The ID of an optional additional entity the issue may be linked to.
   */
  private String otherEntityId;

  public Issue() {
  }

  public Issue(IssueEntity entity, String entityId, EntityType entityType, IssueType issueType,
      IssueLevel issueLevel, String message, StructuredError structuredError, Instant createdAt,
      List<IssueOtherEntity> otherEntities, EntityType otherEntityType, String otherEntityId) {
    this.entity = entity;
    this.entityId = entityId;
    this.entityType = entityType;
    this.issueType = issueType;
    this.issueLevel = issueLevel;
    this.message = message;
    this.structuredError = structuredError;
    this.createdAt = createdAt;
    this.otherEntities = otherEntities;
    this.otherEntityType = otherEntityType;
    this.otherEntityId = otherEntityId;
  }

  /**
   * The entity object on which the issue occurs.
   */
  public IssueEntity getEntity() {
    return entity;
  }

  public void setEntity(IssueEntity entity) {
    this.entity = entity;
  }

  /**
   * The ID of the entity on which the issue occurs.
   */
  public String getEntityId() {
    return entityId;
  }

  public void setEntityId(String entityId) {
    this.entityId = entityId;
  }

  /**
   * The type of the entity on which the issue occurs.
   */
  public EntityType getEntityType() {
    return entityType;
  }

  public void setEntityType(EntityType entityType) {
    this.entityType = entityType;
  }

  /**
   * The type of issue.
   */
  public IssueType getIssueType() {
    return issueType;
  }

  public void setIssueType(IssueType issueType) {
    this.issueType = issueType;
  }

  /**
   * The severity level of the issue.
   */
  public IssueLevel getIssueLevel() {
    return issueLevel;
  }

  public void setIssueLevel(IssueLevel issueLevel) {
    this.issueLevel = issueLevel;
  }

  /**
   * The message describing the issue.
   */
  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }

  /**
   * The categorised error behind this issue, when the agent provided one. Prefer this over message when present; it carries the category, hint, affected resource and missing permissions.
   */
  public StructuredError getStructuredError() {
    return structuredError;
  }

  public void setStructuredError(StructuredError structuredError) {
    this.structuredError = structuredError;
  }

  /**
   * The time at which the issue was initially raised.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * The list of additional entities the issue may be linked to.
   */
  public List<IssueOtherEntity> getOtherEntities() {
    return otherEntities;
  }

  public void setOtherEntities(List<IssueOtherEntity> otherEntities) {
    this.otherEntities = otherEntities;
  }

  /**
   * The type of an optional additional entity the issue may be linked to.
   */
  public EntityType getOtherEntityType() {
    return otherEntityType;
  }

  public void setOtherEntityType(EntityType otherEntityType) {
    this.otherEntityType = otherEntityType;
  }

  /**
   * The ID of an optional additional entity the issue may be linked to.
   */
  public String getOtherEntityId() {
    return otherEntityId;
  }

  public void setOtherEntityId(String otherEntityId) {
    this.otherEntityId = otherEntityId;
  }

  @Override
  public String toString() {
    return "Issue{entity='" + entity + "', entityId='" + entityId + "', entityType='" + entityType + "', issueType='" + issueType + "', issueLevel='" + issueLevel + "', message='" + message + "', structuredError='" + structuredError + "', createdAt='" + createdAt + "', otherEntities='" + otherEntities + "', otherEntityType='" + otherEntityType + "', otherEntityId='" + otherEntityId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Issue that = (Issue) o;
    return Objects.equals(entity, that.entity) &&
        Objects.equals(entityId, that.entityId) &&
        Objects.equals(entityType, that.entityType) &&
        Objects.equals(issueType, that.issueType) &&
        Objects.equals(issueLevel, that.issueLevel) &&
        Objects.equals(message, that.message) &&
        Objects.equals(structuredError, that.structuredError) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(otherEntities, that.otherEntities) &&
        Objects.equals(otherEntityType, that.otherEntityType) &&
        Objects.equals(otherEntityId, that.otherEntityId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(entity, entityId, entityType, issueType, issueLevel, message, structuredError, createdAt, otherEntities, otherEntityType, otherEntityId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The entity object on which the issue occurs.
     */
    private IssueEntity entity;

    /**
     * The ID of the entity on which the issue occurs.
     */
    private String entityId;

    /**
     * The type of the entity on which the issue occurs.
     */
    private EntityType entityType;

    /**
     * The type of issue.
     */
    private IssueType issueType;

    /**
     * The severity level of the issue.
     */
    private IssueLevel issueLevel;

    /**
     * The message describing the issue.
     */
    private String message;

    /**
     * The categorised error behind this issue, when the agent provided one. Prefer this over message when present; it carries the category, hint, affected resource and missing permissions.
     */
    private StructuredError structuredError;

    /**
     * The time at which the issue was initially raised.
     */
    private Instant createdAt;

    /**
     * The list of additional entities the issue may be linked to.
     */
    private List<IssueOtherEntity> otherEntities;

    /**
     * The type of an optional additional entity the issue may be linked to.
     */
    private EntityType otherEntityType;

    /**
     * The ID of an optional additional entity the issue may be linked to.
     */
    private String otherEntityId;

    public Issue build() {
      Issue result = new Issue();
      result.entity = this.entity;
      result.entityId = this.entityId;
      result.entityType = this.entityType;
      result.issueType = this.issueType;
      result.issueLevel = this.issueLevel;
      result.message = this.message;
      result.structuredError = this.structuredError;
      result.createdAt = this.createdAt;
      result.otherEntities = this.otherEntities;
      result.otherEntityType = this.otherEntityType;
      result.otherEntityId = this.otherEntityId;
      return result;
    }

    /**
     * The entity object on which the issue occurs.
     */
    public Builder entity(IssueEntity entity) {
      this.entity = entity;
      return this;
    }

    /**
     * The ID of the entity on which the issue occurs.
     */
    public Builder entityId(String entityId) {
      this.entityId = entityId;
      return this;
    }

    /**
     * The type of the entity on which the issue occurs.
     */
    public Builder entityType(EntityType entityType) {
      this.entityType = entityType;
      return this;
    }

    /**
     * The type of issue.
     */
    public Builder issueType(IssueType issueType) {
      this.issueType = issueType;
      return this;
    }

    /**
     * The severity level of the issue.
     */
    public Builder issueLevel(IssueLevel issueLevel) {
      this.issueLevel = issueLevel;
      return this;
    }

    /**
     * The message describing the issue.
     */
    public Builder message(String message) {
      this.message = message;
      return this;
    }

    /**
     * The categorised error behind this issue, when the agent provided one. Prefer this over message when present; it carries the category, hint, affected resource and missing permissions.
     */
    public Builder structuredError(StructuredError structuredError) {
      this.structuredError = structuredError;
      return this;
    }

    /**
     * The time at which the issue was initially raised.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * The list of additional entities the issue may be linked to.
     */
    public Builder otherEntities(List<IssueOtherEntity> otherEntities) {
      this.otherEntities = otherEntities;
      return this;
    }

    /**
     * The type of an optional additional entity the issue may be linked to.
     */
    public Builder otherEntityType(EntityType otherEntityType) {
      this.otherEntityType = otherEntityType;
      return this;
    }

    /**
     * The ID of an optional additional entity the issue may be linked to.
     */
    public Builder otherEntityId(String otherEntityId) {
      this.otherEntityId = otherEntityId;
      return this;
    }
  }
}
