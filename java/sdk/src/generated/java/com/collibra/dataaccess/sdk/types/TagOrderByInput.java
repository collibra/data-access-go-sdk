package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Specifies the sorting possibilities for lists of tags.
 */
@Generated
public class TagOrderByInput {
  private Sort key;

  private Sort stringValue;

  public TagOrderByInput() {
  }

  public TagOrderByInput(Sort key, Sort stringValue) {
    this.key = key;
    this.stringValue = stringValue;
  }

  public Sort getKey() {
    return key;
  }

  public void setKey(Sort key) {
    this.key = key;
  }

  public Sort getStringValue() {
    return stringValue;
  }

  public void setStringValue(Sort stringValue) {
    this.stringValue = stringValue;
  }

  @Override
  public String toString() {
    return "TagOrderByInput{key='" + key + "', stringValue='" + stringValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagOrderByInput that = (TagOrderByInput) o;
    return Objects.equals(key, that.key) &&
        Objects.equals(stringValue, that.stringValue);
  }

  @Override
  public int hashCode() {
    return Objects.hash(key, stringValue);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort key;

    private Sort stringValue;

    public TagOrderByInput build() {
      TagOrderByInput result = new TagOrderByInput();
      result.key = this.key;
      result.stringValue = this.stringValue;
      return result;
    }

    public Builder key(Sort key) {
      this.key = key;
      return this;
    }

    public Builder stringValue(Sort stringValue) {
      this.stringValue = stringValue;
      return this;
    }
  }
}
