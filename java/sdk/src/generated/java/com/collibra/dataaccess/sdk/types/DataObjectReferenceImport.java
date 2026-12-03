package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DataObjectReferenceImport {
  private String fullName;

  private String type;

  public DataObjectReferenceImport() {
  }

  public DataObjectReferenceImport(String fullName, String type) {
    this.fullName = fullName;
    this.type = type;
  }

  public String getFullName() {
    return fullName;
  }

  public void setFullName(String fullName) {
    this.fullName = fullName;
  }

  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  @Override
  public String toString() {
    return "DataObjectReferenceImport{fullName='" + fullName + "', type='" + type + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectReferenceImport that = (DataObjectReferenceImport) o;
    return Objects.equals(fullName, that.fullName) &&
        Objects.equals(type, that.type);
  }

  @Override
  public int hashCode() {
    return Objects.hash(fullName, type);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String fullName;

    private String type;

    public DataObjectReferenceImport build() {
      DataObjectReferenceImport result = new DataObjectReferenceImport();
      result.fullName = this.fullName;
      result.type = this.type;
      return result;
    }

    public Builder fullName(String fullName) {
      this.fullName = fullName;
      return this;
    }

    public Builder type(String type) {
      this.type = type;
      return this;
    }
  }
}
