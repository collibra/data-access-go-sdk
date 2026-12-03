package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents a tag (key/value pair) on an entity.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class Tag implements TagResult {
  /**
   * The key of the tag.
   */
  private String key;

  /**
   * The string value of the tag.
   */
  private String stringValue;

  /**
   * Indicates if this tag was set directly on the entity or if it was inherited from a parent entity.
   */
  private Boolean inherited;

  /**
   * The source of the tag to differentiate between where the tag was coming from (e.g. the data source itself, Collibra catalog, ...).
   */
  private String source;

  /**
   * Time when the tag was first created.
   */
  private Instant createdAt;

  /**
   * Time when the tag was last modified.
   */
  private Instant modifiedAt;

  public Tag() {
  }

  public Tag(String key, String stringValue, Boolean inherited, String source, Instant createdAt,
      Instant modifiedAt) {
    this.key = key;
    this.stringValue = stringValue;
    this.inherited = inherited;
    this.source = source;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
  }

  /**
   * The key of the tag.
   */
  public String getKey() {
    return key;
  }

  public void setKey(String key) {
    this.key = key;
  }

  /**
   * The string value of the tag.
   */
  public String getStringValue() {
    return stringValue;
  }

  public void setStringValue(String stringValue) {
    this.stringValue = stringValue;
  }

  /**
   * Indicates if this tag was set directly on the entity or if it was inherited from a parent entity.
   */
  public Boolean getInherited() {
    return inherited;
  }

  public void setInherited(Boolean inherited) {
    this.inherited = inherited;
  }

  /**
   * The source of the tag to differentiate between where the tag was coming from (e.g. the data source itself, Collibra catalog, ...).
   */
  public String getSource() {
    return source;
  }

  public void setSource(String source) {
    this.source = source;
  }

  /**
   * Time when the tag was first created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * Time when the tag was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  @Override
  public String toString() {
    return "Tag{key='" + key + "', stringValue='" + stringValue + "', inherited='" + inherited + "', source='" + source + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Tag that = (Tag) o;
    return Objects.equals(key, that.key) &&
        Objects.equals(stringValue, that.stringValue) &&
        Objects.equals(inherited, that.inherited) &&
        Objects.equals(source, that.source) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(key, stringValue, inherited, source, createdAt, modifiedAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The key of the tag.
     */
    private String key;

    /**
     * The string value of the tag.
     */
    private String stringValue;

    /**
     * Indicates if this tag was set directly on the entity or if it was inherited from a parent entity.
     */
    private Boolean inherited;

    /**
     * The source of the tag to differentiate between where the tag was coming from (e.g. the data source itself, Collibra catalog, ...).
     */
    private String source;

    /**
     * Time when the tag was first created.
     */
    private Instant createdAt;

    /**
     * Time when the tag was last modified.
     */
    private Instant modifiedAt;

    public Tag build() {
      Tag result = new Tag();
      result.key = this.key;
      result.stringValue = this.stringValue;
      result.inherited = this.inherited;
      result.source = this.source;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      return result;
    }

    /**
     * The key of the tag.
     */
    public Builder key(String key) {
      this.key = key;
      return this;
    }

    /**
     * The string value of the tag.
     */
    public Builder stringValue(String stringValue) {
      this.stringValue = stringValue;
      return this;
    }

    /**
     * Indicates if this tag was set directly on the entity or if it was inherited from a parent entity.
     */
    public Builder inherited(Boolean inherited) {
      this.inherited = inherited;
      return this;
    }

    /**
     * The source of the tag to differentiate between where the tag was coming from (e.g. the data source itself, Collibra catalog, ...).
     */
    public Builder source(String source) {
      this.source = source;
      return this;
    }

    /**
     * Time when the tag was first created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * Time when the tag was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }
  }
}
