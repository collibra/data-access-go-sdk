package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class SyncParameterValueInput {
  private String path;

  private Object value;

  public SyncParameterValueInput() {
  }

  public SyncParameterValueInput(String path, Object value) {
    this.path = path;
    this.value = value;
  }

  public String getPath() {
    return path;
  }

  public void setPath(String path) {
    this.path = path;
  }

  public Object getValue() {
    return value;
  }

  public void setValue(Object value) {
    this.value = value;
  }

  @Override
  public String toString() {
    return "SyncParameterValueInput{path='" + path + "', value='" + value + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SyncParameterValueInput that = (SyncParameterValueInput) o;
    return Objects.equals(path, that.path) &&
        Objects.equals(value, that.value);
  }

  @Override
  public int hashCode() {
    return Objects.hash(path, value);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String path;

    private Object value;

    public SyncParameterValueInput build() {
      SyncParameterValueInput result = new SyncParameterValueInput();
      result.path = this.path;
      result.value = this.value;
      return result;
    }

    public Builder path(String path) {
      this.path = path;
      return this;
    }

    public Builder value(Object value) {
      this.value = value;
      return this;
    }
  }
}
