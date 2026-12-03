package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Specifies the filter options to filter lists of tags.
 */
@Generated
public class TagFilter {
  /**
   * Only return tags with a specify key.
   */
  private String key;

  /**
   * Only return tags with a specific string value.
   */
  private String stringValue;

  public TagFilter() {
  }

  public TagFilter(String key, String stringValue) {
    this.key = key;
    this.stringValue = stringValue;
  }

  /**
   * Only return tags with a specify key.
   */
  public String getKey() {
    return key;
  }

  public void setKey(String key) {
    this.key = key;
  }

  /**
   * Only return tags with a specific string value.
   */
  public String getStringValue() {
    return stringValue;
  }

  public void setStringValue(String stringValue) {
    this.stringValue = stringValue;
  }

  @Override
  public String toString() {
    return "TagFilter{key='" + key + "', stringValue='" + stringValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagFilter that = (TagFilter) o;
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
    /**
     * Only return tags with a specify key.
     */
    private String key;

    /**
     * Only return tags with a specific string value.
     */
    private String stringValue;

    public TagFilter build() {
      TagFilter result = new TagFilter();
      result.key = this.key;
      result.stringValue = this.stringValue;
      return result;
    }

    /**
     * Only return tags with a specify key.
     */
    public Builder key(String key) {
      this.key = key;
      return this;
    }

    /**
     * Only return tags with a specific string value.
     */
    public Builder stringValue(String stringValue) {
      this.stringValue = stringValue;
      return this;
    }
  }
}
