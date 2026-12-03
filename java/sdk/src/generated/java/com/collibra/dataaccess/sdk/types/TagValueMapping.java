package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Describes how the value of a tag is computed from a source asset.
 */
@Generated
public class TagValueMapping {
  /**
   * Where the tag value comes from.
   */
  private TagValueSource source;

  /**
   * The Attribute Type UUID to read. Required when source is ATTRIBUTE.
   */
  private String attributeTypeId;

  public TagValueMapping() {
  }

  public TagValueMapping(TagValueSource source, String attributeTypeId) {
    this.source = source;
    this.attributeTypeId = attributeTypeId;
  }

  /**
   * Where the tag value comes from.
   */
  public TagValueSource getSource() {
    return source;
  }

  public void setSource(TagValueSource source) {
    this.source = source;
  }

  /**
   * The Attribute Type UUID to read. Required when source is ATTRIBUTE.
   */
  public String getAttributeTypeId() {
    return attributeTypeId;
  }

  public void setAttributeTypeId(String attributeTypeId) {
    this.attributeTypeId = attributeTypeId;
  }

  @Override
  public String toString() {
    return "TagValueMapping{source='" + source + "', attributeTypeId='" + attributeTypeId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagValueMapping that = (TagValueMapping) o;
    return Objects.equals(source, that.source) &&
        Objects.equals(attributeTypeId, that.attributeTypeId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(source, attributeTypeId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Where the tag value comes from.
     */
    private TagValueSource source;

    /**
     * The Attribute Type UUID to read. Required when source is ATTRIBUTE.
     */
    private String attributeTypeId;

    public TagValueMapping build() {
      TagValueMapping result = new TagValueMapping();
      result.source = this.source;
      result.attributeTypeId = this.attributeTypeId;
      return result;
    }

    /**
     * Where the tag value comes from.
     */
    public Builder source(TagValueSource source) {
      this.source = source;
      return this;
    }

    /**
     * The Attribute Type UUID to read. Required when source is ATTRIBUTE.
     */
    public Builder attributeTypeId(String attributeTypeId) {
      this.attributeTypeId = attributeTypeId;
      return this;
    }
  }
}
