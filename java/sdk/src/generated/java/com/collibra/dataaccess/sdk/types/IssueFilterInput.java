package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the possible filter options for listing issues.
 */
@Generated
public class IssueFilterInput {
  /**
   * Filter by the specific entity the issue is attached to.
   */
  private String entityId;

  /**
   * Filter by the type of entity the issue is attached to.
   */
  private EntityType entityType;

  /**
   * Filter by issue type.
   */
  private IssueType issueType;

  /**
   * Filter by severity level.
   */
  private IssueLevel issueLevel;

  /**
   * Filter by the additional entity the issue is attached to.
   */
  private String otherEntityId;

  /**
   * Filter by the type of the additional entity the issue is attached to.
   */
  private EntityType otherEntityType;

  public IssueFilterInput() {
  }

  public IssueFilterInput(String entityId, EntityType entityType, IssueType issueType,
      IssueLevel issueLevel, String otherEntityId, EntityType otherEntityType) {
    this.entityId = entityId;
    this.entityType = entityType;
    this.issueType = issueType;
    this.issueLevel = issueLevel;
    this.otherEntityId = otherEntityId;
    this.otherEntityType = otherEntityType;
  }

  /**
   * Filter by the specific entity the issue is attached to.
   */
  public String getEntityId() {
    return entityId;
  }

  public void setEntityId(String entityId) {
    this.entityId = entityId;
  }

  /**
   * Filter by the type of entity the issue is attached to.
   */
  public EntityType getEntityType() {
    return entityType;
  }

  public void setEntityType(EntityType entityType) {
    this.entityType = entityType;
  }

  /**
   * Filter by issue type.
   */
  public IssueType getIssueType() {
    return issueType;
  }

  public void setIssueType(IssueType issueType) {
    this.issueType = issueType;
  }

  /**
   * Filter by severity level.
   */
  public IssueLevel getIssueLevel() {
    return issueLevel;
  }

  public void setIssueLevel(IssueLevel issueLevel) {
    this.issueLevel = issueLevel;
  }

  /**
   * Filter by the additional entity the issue is attached to.
   */
  public String getOtherEntityId() {
    return otherEntityId;
  }

  public void setOtherEntityId(String otherEntityId) {
    this.otherEntityId = otherEntityId;
  }

  /**
   * Filter by the type of the additional entity the issue is attached to.
   */
  public EntityType getOtherEntityType() {
    return otherEntityType;
  }

  public void setOtherEntityType(EntityType otherEntityType) {
    this.otherEntityType = otherEntityType;
  }

  @Override
  public String toString() {
    return "IssueFilterInput{entityId='" + entityId + "', entityType='" + entityType + "', issueType='" + issueType + "', issueLevel='" + issueLevel + "', otherEntityId='" + otherEntityId + "', otherEntityType='" + otherEntityType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    IssueFilterInput that = (IssueFilterInput) o;
    return Objects.equals(entityId, that.entityId) &&
        Objects.equals(entityType, that.entityType) &&
        Objects.equals(issueType, that.issueType) &&
        Objects.equals(issueLevel, that.issueLevel) &&
        Objects.equals(otherEntityId, that.otherEntityId) &&
        Objects.equals(otherEntityType, that.otherEntityType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(entityId, entityType, issueType, issueLevel, otherEntityId, otherEntityType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Filter by the specific entity the issue is attached to.
     */
    private String entityId;

    /**
     * Filter by the type of entity the issue is attached to.
     */
    private EntityType entityType;

    /**
     * Filter by issue type.
     */
    private IssueType issueType;

    /**
     * Filter by severity level.
     */
    private IssueLevel issueLevel;

    /**
     * Filter by the additional entity the issue is attached to.
     */
    private String otherEntityId;

    /**
     * Filter by the type of the additional entity the issue is attached to.
     */
    private EntityType otherEntityType;

    public IssueFilterInput build() {
      IssueFilterInput result = new IssueFilterInput();
      result.entityId = this.entityId;
      result.entityType = this.entityType;
      result.issueType = this.issueType;
      result.issueLevel = this.issueLevel;
      result.otherEntityId = this.otherEntityId;
      result.otherEntityType = this.otherEntityType;
      return result;
    }

    /**
     * Filter by the specific entity the issue is attached to.
     */
    public Builder entityId(String entityId) {
      this.entityId = entityId;
      return this;
    }

    /**
     * Filter by the type of entity the issue is attached to.
     */
    public Builder entityType(EntityType entityType) {
      this.entityType = entityType;
      return this;
    }

    /**
     * Filter by issue type.
     */
    public Builder issueType(IssueType issueType) {
      this.issueType = issueType;
      return this;
    }

    /**
     * Filter by severity level.
     */
    public Builder issueLevel(IssueLevel issueLevel) {
      this.issueLevel = issueLevel;
      return this;
    }

    /**
     * Filter by the additional entity the issue is attached to.
     */
    public Builder otherEntityId(String otherEntityId) {
      this.otherEntityId = otherEntityId;
      return this;
    }

    /**
     * Filter by the type of the additional entity the issue is attached to.
     */
    public Builder otherEntityType(EntityType otherEntityType) {
      this.otherEntityType = otherEntityType;
      return this;
    }
  }
}
