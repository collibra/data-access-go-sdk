package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ExportDataObjectReference {
  private String fullName;

  private String id;

  private String type;

  public ExportDataObjectReference() {
  }

  public ExportDataObjectReference(String fullName, String id, String type) {
    this.fullName = fullName;
    this.id = id;
    this.type = type;
  }

  public String getFullName() {
    return fullName;
  }

  public void setFullName(String fullName) {
    this.fullName = fullName;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  @Override
  public String toString() {
    return "ExportDataObjectReference{fullName='" + fullName + "', id='" + id + "', type='" + type + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportDataObjectReference that = (ExportDataObjectReference) o;
    return Objects.equals(fullName, that.fullName) &&
        Objects.equals(id, that.id) &&
        Objects.equals(type, that.type);
  }

  @Override
  public int hashCode() {
    return Objects.hash(fullName, id, type);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String fullName;

    private String id;

    private String type;

    public ExportDataObjectReference build() {
      ExportDataObjectReference result = new ExportDataObjectReference();
      result.fullName = this.fullName;
      result.id = this.id;
      result.type = this.type;
      return result;
    }

    public Builder fullName(String fullName) {
      this.fullName = fullName;
      return this;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder type(String type) {
      this.type = type;
      return this;
    }
  }
}
