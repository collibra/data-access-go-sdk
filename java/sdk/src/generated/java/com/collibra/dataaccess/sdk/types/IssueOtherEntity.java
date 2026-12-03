package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents an additional entity that an issue is linked to.
 */
@Generated
public class IssueOtherEntity {
  /**
   * The type of the additional entity.
   */
  private EntityType entityType;

  /**
   * The ID of the additional entity.
   */
  private String entityId;

  public IssueOtherEntity() {
  }

  public IssueOtherEntity(EntityType entityType, String entityId) {
    this.entityType = entityType;
    this.entityId = entityId;
  }

  /**
   * The type of the additional entity.
   */
  public EntityType getEntityType() {
    return entityType;
  }

  public void setEntityType(EntityType entityType) {
    this.entityType = entityType;
  }

  /**
   * The ID of the additional entity.
   */
  public String getEntityId() {
    return entityId;
  }

  public void setEntityId(String entityId) {
    this.entityId = entityId;
  }

  @Override
  public String toString() {
    return "IssueOtherEntity{entityType='" + entityType + "', entityId='" + entityId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    IssueOtherEntity that = (IssueOtherEntity) o;
    return Objects.equals(entityType, that.entityType) &&
        Objects.equals(entityId, that.entityId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(entityType, entityId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The type of the additional entity.
     */
    private EntityType entityType;

    /**
     * The ID of the additional entity.
     */
    private String entityId;

    public IssueOtherEntity build() {
      IssueOtherEntity result = new IssueOtherEntity();
      result.entityType = this.entityType;
      result.entityId = this.entityId;
      return result;
    }

    /**
     * The type of the additional entity.
     */
    public Builder entityType(EntityType entityType) {
      this.entityType = entityType;
      return this;
    }

    /**
     * The ID of the additional entity.
     */
    public Builder entityId(String entityId) {
      this.entityId = entityId;
      return this;
    }
  }
}
