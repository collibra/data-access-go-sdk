package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class TagValueMappingInput {
  private TagValueSource source;

  private String attributeTypeId;

  public TagValueMappingInput() {
  }

  public TagValueMappingInput(TagValueSource source, String attributeTypeId) {
    this.source = source;
    this.attributeTypeId = attributeTypeId;
  }

  public TagValueSource getSource() {
    return source;
  }

  public void setSource(TagValueSource source) {
    this.source = source;
  }

  public String getAttributeTypeId() {
    return attributeTypeId;
  }

  public void setAttributeTypeId(String attributeTypeId) {
    this.attributeTypeId = attributeTypeId;
  }

  @Override
  public String toString() {
    return "TagValueMappingInput{source='" + source + "', attributeTypeId='" + attributeTypeId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagValueMappingInput that = (TagValueMappingInput) o;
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
    private TagValueSource source;

    private String attributeTypeId;

    public TagValueMappingInput build() {
      TagValueMappingInput result = new TagValueMappingInput();
      result.source = this.source;
      result.attributeTypeId = this.attributeTypeId;
      return result;
    }

    public Builder source(TagValueSource source) {
      this.source = source;
      return this;
    }

    public Builder attributeTypeId(String attributeTypeId) {
      this.attributeTypeId = attributeTypeId;
      return this;
    }
  }
}
