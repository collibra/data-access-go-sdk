package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to create or update a tag on an entity.
 */
@Generated
public class TagInput {
  /**
   * The ID of the entity on which to add the tag.
   */
  private String entity;

  /**
   * The tag key.
   */
  private String key;

  /**
   * The tag string value.
   */
  private String stringValue;

  public TagInput() {
  }

  public TagInput(String entity, String key, String stringValue) {
    this.entity = entity;
    this.key = key;
    this.stringValue = stringValue;
  }

  /**
   * The ID of the entity on which to add the tag.
   */
  public String getEntity() {
    return entity;
  }

  public void setEntity(String entity) {
    this.entity = entity;
  }

  /**
   * The tag key.
   */
  public String getKey() {
    return key;
  }

  public void setKey(String key) {
    this.key = key;
  }

  /**
   * The tag string value.
   */
  public String getStringValue() {
    return stringValue;
  }

  public void setStringValue(String stringValue) {
    this.stringValue = stringValue;
  }

  @Override
  public String toString() {
    return "TagInput{entity='" + entity + "', key='" + key + "', stringValue='" + stringValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagInput that = (TagInput) o;
    return Objects.equals(entity, that.entity) &&
        Objects.equals(key, that.key) &&
        Objects.equals(stringValue, that.stringValue);
  }

  @Override
  public int hashCode() {
    return Objects.hash(entity, key, stringValue);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the entity on which to add the tag.
     */
    private String entity;

    /**
     * The tag key.
     */
    private String key;

    /**
     * The tag string value.
     */
    private String stringValue;

    public TagInput build() {
      TagInput result = new TagInput();
      result.entity = this.entity;
      result.key = this.key;
      result.stringValue = this.stringValue;
      return result;
    }

    /**
     * The ID of the entity on which to add the tag.
     */
    public Builder entity(String entity) {
      this.entity = entity;
      return this;
    }

    /**
     * The tag key.
     */
    public Builder key(String key) {
      this.key = key;
      return this;
    }

    /**
     * The tag string value.
     */
    public Builder stringValue(String stringValue) {
      this.stringValue = stringValue;
      return this;
    }
  }
}
