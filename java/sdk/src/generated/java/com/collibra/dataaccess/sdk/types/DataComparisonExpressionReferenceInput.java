package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to reference a data object.
 */
@Generated
public class DataComparisonExpressionReferenceInput {
  /**
   * The way you want to reference the data object.
   */
  private DataComparisonExpressionEntityType entityType;

  /**
   * The data object ID or column name. Not used for a reference by tag.
   */
  private String entityId;

  /**
   * Required for a reference by tag: the tag key of the column.
   */
  private String tagKey;

  /**
   * For a reference by tag: when set, the column must carry this value for the key; when empty, any value matches.
   */
  private String tagValue;

  public DataComparisonExpressionReferenceInput() {
  }

  public DataComparisonExpressionReferenceInput(DataComparisonExpressionEntityType entityType,
      String entityId, String tagKey, String tagValue) {
    this.entityType = entityType;
    this.entityId = entityId;
    this.tagKey = tagKey;
    this.tagValue = tagValue;
  }

  /**
   * The way you want to reference the data object.
   */
  public DataComparisonExpressionEntityType getEntityType() {
    return entityType;
  }

  public void setEntityType(DataComparisonExpressionEntityType entityType) {
    this.entityType = entityType;
  }

  /**
   * The data object ID or column name. Not used for a reference by tag.
   */
  public String getEntityId() {
    return entityId;
  }

  public void setEntityId(String entityId) {
    this.entityId = entityId;
  }

  /**
   * Required for a reference by tag: the tag key of the column.
   */
  public String getTagKey() {
    return tagKey;
  }

  public void setTagKey(String tagKey) {
    this.tagKey = tagKey;
  }

  /**
   * For a reference by tag: when set, the column must carry this value for the key; when empty, any value matches.
   */
  public String getTagValue() {
    return tagValue;
  }

  public void setTagValue(String tagValue) {
    this.tagValue = tagValue;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionReferenceInput{entityType='" + entityType + "', entityId='" + entityId + "', tagKey='" + tagKey + "', tagValue='" + tagValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionReferenceInput that = (DataComparisonExpressionReferenceInput) o;
    return Objects.equals(entityType, that.entityType) &&
        Objects.equals(entityId, that.entityId) &&
        Objects.equals(tagKey, that.tagKey) &&
        Objects.equals(tagValue, that.tagValue);
  }

  @Override
  public int hashCode() {
    return Objects.hash(entityType, entityId, tagKey, tagValue);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The way you want to reference the data object.
     */
    private DataComparisonExpressionEntityType entityType;

    /**
     * The data object ID or column name. Not used for a reference by tag.
     */
    private String entityId;

    /**
     * Required for a reference by tag: the tag key of the column.
     */
    private String tagKey;

    /**
     * For a reference by tag: when set, the column must carry this value for the key; when empty, any value matches.
     */
    private String tagValue;

    public DataComparisonExpressionReferenceInput build() {
      DataComparisonExpressionReferenceInput result = new DataComparisonExpressionReferenceInput();
      result.entityType = this.entityType;
      result.entityId = this.entityId;
      result.tagKey = this.tagKey;
      result.tagValue = this.tagValue;
      return result;
    }

    /**
     * The way you want to reference the data object.
     */
    public Builder entityType(DataComparisonExpressionEntityType entityType) {
      this.entityType = entityType;
      return this;
    }

    /**
     * The data object ID or column name. Not used for a reference by tag.
     */
    public Builder entityId(String entityId) {
      this.entityId = entityId;
      return this;
    }

    /**
     * Required for a reference by tag: the tag key of the column.
     */
    public Builder tagKey(String tagKey) {
      this.tagKey = tagKey;
      return this;
    }

    /**
     * For a reference by tag: when set, the column must carry this value for the key; when empty, any value matches.
     */
    public Builder tagValue(String tagValue) {
      this.tagValue = tagValue;
      return this;
    }
  }
}
