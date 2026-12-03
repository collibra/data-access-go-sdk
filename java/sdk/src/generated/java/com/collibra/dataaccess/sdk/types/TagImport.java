package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class TagImport {
  private String key;

  private String value;

  private String source;

  public TagImport() {
  }

  public TagImport(String key, String value, String source) {
    this.key = key;
    this.value = value;
    this.source = source;
  }

  public String getKey() {
    return key;
  }

  public void setKey(String key) {
    this.key = key;
  }

  public String getValue() {
    return value;
  }

  public void setValue(String value) {
    this.value = value;
  }

  public String getSource() {
    return source;
  }

  public void setSource(String source) {
    this.source = source;
  }

  @Override
  public String toString() {
    return "TagImport{key='" + key + "', value='" + value + "', source='" + source + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagImport that = (TagImport) o;
    return Objects.equals(key, that.key) &&
        Objects.equals(value, that.value) &&
        Objects.equals(source, that.source);
  }

  @Override
  public int hashCode() {
    return Objects.hash(key, value, source);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String key;

    private String value;

    private String source;

    public TagImport build() {
      TagImport result = new TagImport();
      result.key = this.key;
      result.value = this.value;
      result.source = this.source;
      return result;
    }

    public Builder key(String key) {
      this.key = key;
      return this;
    }

    public Builder value(String value) {
      this.value = value;
      return this;
    }

    public Builder source(String source) {
      this.source = source;
      return this;
    }
  }
}
