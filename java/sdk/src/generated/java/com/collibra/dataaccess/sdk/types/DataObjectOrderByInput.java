package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Specifies the sorting options for a list of data objects.
 */
@Generated
public class DataObjectOrderByInput {
  private Sort name;

  private Sort fullName;

  private Sort type;

  /**
   * Sort by the full path, comparing it segment by segment so parents sort immediately before their children (depth-first tree order). Case-insensitive.
   */
  private Sort fullPath;

  public DataObjectOrderByInput() {
  }

  public DataObjectOrderByInput(Sort name, Sort fullName, Sort type, Sort fullPath) {
    this.name = name;
    this.fullName = fullName;
    this.type = type;
    this.fullPath = fullPath;
  }

  public Sort getName() {
    return name;
  }

  public void setName(Sort name) {
    this.name = name;
  }

  public Sort getFullName() {
    return fullName;
  }

  public void setFullName(Sort fullName) {
    this.fullName = fullName;
  }

  public Sort getType() {
    return type;
  }

  public void setType(Sort type) {
    this.type = type;
  }

  /**
   * Sort by the full path, comparing it segment by segment so parents sort immediately before their children (depth-first tree order). Case-insensitive.
   */
  public Sort getFullPath() {
    return fullPath;
  }

  public void setFullPath(Sort fullPath) {
    this.fullPath = fullPath;
  }

  @Override
  public String toString() {
    return "DataObjectOrderByInput{name='" + name + "', fullName='" + fullName + "', type='" + type + "', fullPath='" + fullPath + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectOrderByInput that = (DataObjectOrderByInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(fullName, that.fullName) &&
        Objects.equals(type, that.type) &&
        Objects.equals(fullPath, that.fullPath);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, fullName, type, fullPath);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort name;

    private Sort fullName;

    private Sort type;

    /**
     * Sort by the full path, comparing it segment by segment so parents sort immediately before their children (depth-first tree order). Case-insensitive.
     */
    private Sort fullPath;

    public DataObjectOrderByInput build() {
      DataObjectOrderByInput result = new DataObjectOrderByInput();
      result.name = this.name;
      result.fullName = this.fullName;
      result.type = this.type;
      result.fullPath = this.fullPath;
      return result;
    }

    public Builder name(Sort name) {
      this.name = name;
      return this;
    }

    public Builder fullName(Sort fullName) {
      this.fullName = fullName;
      return this;
    }

    public Builder type(Sort type) {
      this.type = type;
      return this;
    }

    /**
     * Sort by the full path, comparing it segment by segment so parents sort immediately before their children (depth-first tree order). Case-insensitive.
     */
    public Builder fullPath(Sort fullPath) {
      this.fullPath = fullPath;
      return this;
    }
  }
}
