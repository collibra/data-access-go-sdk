package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to delete a tag.
 */
@Generated
public class TagDeleteInput {
  /**
   * The key of the tag to delete.
   */
  private String key;

  /**
   * The value of the tag to delete.
   */
  private String stringValue;

  /**
   * The ID of the entity from which to delete the tag.
   */
  private String entity;

  public TagDeleteInput() {
  }

  public TagDeleteInput(String key, String stringValue, String entity) {
    this.key = key;
    this.stringValue = stringValue;
    this.entity = entity;
  }

  /**
   * The key of the tag to delete.
   */
  public String getKey() {
    return key;
  }

  public void setKey(String key) {
    this.key = key;
  }

  /**
   * The value of the tag to delete.
   */
  public String getStringValue() {
    return stringValue;
  }

  public void setStringValue(String stringValue) {
    this.stringValue = stringValue;
  }

  /**
   * The ID of the entity from which to delete the tag.
   */
  public String getEntity() {
    return entity;
  }

  public void setEntity(String entity) {
    this.entity = entity;
  }

  @Override
  public String toString() {
    return "TagDeleteInput{key='" + key + "', stringValue='" + stringValue + "', entity='" + entity + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagDeleteInput that = (TagDeleteInput) o;
    return Objects.equals(key, that.key) &&
        Objects.equals(stringValue, that.stringValue) &&
        Objects.equals(entity, that.entity);
  }

  @Override
  public int hashCode() {
    return Objects.hash(key, stringValue, entity);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The key of the tag to delete.
     */
    private String key;

    /**
     * The value of the tag to delete.
     */
    private String stringValue;

    /**
     * The ID of the entity from which to delete the tag.
     */
    private String entity;

    public TagDeleteInput build() {
      TagDeleteInput result = new TagDeleteInput();
      result.key = this.key;
      result.stringValue = this.stringValue;
      result.entity = this.entity;
      return result;
    }

    /**
     * The key of the tag to delete.
     */
    public Builder key(String key) {
      this.key = key;
      return this;
    }

    /**
     * The value of the tag to delete.
     */
    public Builder stringValue(String stringValue) {
      this.stringValue = stringValue;
      return this;
    }

    /**
     * The ID of the entity from which to delete the tag.
     */
    public Builder entity(String entity) {
      this.entity = entity;
      return this;
    }
  }
}
