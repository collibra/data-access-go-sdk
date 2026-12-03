package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents an operand referring to an object in the Collibra Data Access graph
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataComparisonExpressionReference implements DataComparisonExpressionOperand {
  /**
   * The type with which the object is referenced.
   */
  private DataComparisonExpressionEntityType entityType;

  /**
   * The data object ID or column name. Not set for a reference by tag.
   */
  private String entityId;

  /**
   * For a reference by tag: the tag key.
   */
  private String tagKey;

  /**
   * For a reference by tag: the tag value, when the key alone is not specific enough.
   */
  private String tagValue;

  /**
   * The actual data object that is referenced.
   */
  private DataObject item;

  public DataComparisonExpressionReference() {
  }

  public DataComparisonExpressionReference(DataComparisonExpressionEntityType entityType,
      String entityId, String tagKey, String tagValue, DataObject item) {
    this.entityType = entityType;
    this.entityId = entityId;
    this.tagKey = tagKey;
    this.tagValue = tagValue;
    this.item = item;
  }

  /**
   * The type with which the object is referenced.
   */
  public DataComparisonExpressionEntityType getEntityType() {
    return entityType;
  }

  public void setEntityType(DataComparisonExpressionEntityType entityType) {
    this.entityType = entityType;
  }

  /**
   * The data object ID or column name. Not set for a reference by tag.
   */
  public String getEntityId() {
    return entityId;
  }

  public void setEntityId(String entityId) {
    this.entityId = entityId;
  }

  /**
   * For a reference by tag: the tag key.
   */
  public String getTagKey() {
    return tagKey;
  }

  public void setTagKey(String tagKey) {
    this.tagKey = tagKey;
  }

  /**
   * For a reference by tag: the tag value, when the key alone is not specific enough.
   */
  public String getTagValue() {
    return tagValue;
  }

  public void setTagValue(String tagValue) {
    this.tagValue = tagValue;
  }

  /**
   * The actual data object that is referenced.
   */
  public DataObject getItem() {
    return item;
  }

  public void setItem(DataObject item) {
    this.item = item;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionReference{entityType='" + entityType + "', entityId='" + entityId + "', tagKey='" + tagKey + "', tagValue='" + tagValue + "', item='" + item + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionReference that = (DataComparisonExpressionReference) o;
    return Objects.equals(entityType, that.entityType) &&
        Objects.equals(entityId, that.entityId) &&
        Objects.equals(tagKey, that.tagKey) &&
        Objects.equals(tagValue, that.tagValue) &&
        Objects.equals(item, that.item);
  }

  @Override
  public int hashCode() {
    return Objects.hash(entityType, entityId, tagKey, tagValue, item);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The type with which the object is referenced.
     */
    private DataComparisonExpressionEntityType entityType;

    /**
     * The data object ID or column name. Not set for a reference by tag.
     */
    private String entityId;

    /**
     * For a reference by tag: the tag key.
     */
    private String tagKey;

    /**
     * For a reference by tag: the tag value, when the key alone is not specific enough.
     */
    private String tagValue;

    /**
     * The actual data object that is referenced.
     */
    private DataObject item;

    public DataComparisonExpressionReference build() {
      DataComparisonExpressionReference result = new DataComparisonExpressionReference();
      result.entityType = this.entityType;
      result.entityId = this.entityId;
      result.tagKey = this.tagKey;
      result.tagValue = this.tagValue;
      result.item = this.item;
      return result;
    }

    /**
     * The type with which the object is referenced.
     */
    public Builder entityType(DataComparisonExpressionEntityType entityType) {
      this.entityType = entityType;
      return this;
    }

    /**
     * The data object ID or column name. Not set for a reference by tag.
     */
    public Builder entityId(String entityId) {
      this.entityId = entityId;
      return this;
    }

    /**
     * For a reference by tag: the tag key.
     */
    public Builder tagKey(String tagKey) {
      this.tagKey = tagKey;
      return this;
    }

    /**
     * For a reference by tag: the tag value, when the key alone is not specific enough.
     */
    public Builder tagValue(String tagValue) {
      this.tagValue = tagValue;
      return this;
    }

    /**
     * The actual data object that is referenced.
     */
    public Builder item(DataObject item) {
      this.item = item;
      return this;
    }
  }
}
