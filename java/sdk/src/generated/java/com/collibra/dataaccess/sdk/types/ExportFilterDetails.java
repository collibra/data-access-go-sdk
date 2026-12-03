package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ExportFilterDetails {
  private String id;

  private String name;

  private String description;

  private String namingHint;

  private boolean delete;

  public ExportFilterDetails() {
  }

  public ExportFilterDetails(String id, String name, String description, String namingHint,
      boolean delete) {
    this.id = id;
    this.name = name;
    this.description = description;
    this.namingHint = namingHint;
    this.delete = delete;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public String getNamingHint() {
    return namingHint;
  }

  public void setNamingHint(String namingHint) {
    this.namingHint = namingHint;
  }

  public boolean getDelete() {
    return delete;
  }

  public void setDelete(boolean delete) {
    this.delete = delete;
  }

  @Override
  public String toString() {
    return "ExportFilterDetails{id='" + id + "', name='" + name + "', description='" + description + "', namingHint='" + namingHint + "', delete='" + delete + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportFilterDetails that = (ExportFilterDetails) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(namingHint, that.namingHint) &&
        delete == that.delete;
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, description, namingHint, delete);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private String name;

    private String description;

    private String namingHint;

    private boolean delete;

    public ExportFilterDetails build() {
      ExportFilterDetails result = new ExportFilterDetails();
      result.id = this.id;
      result.name = this.name;
      result.description = this.description;
      result.namingHint = this.namingHint;
      result.delete = this.delete;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder namingHint(String namingHint) {
      this.namingHint = namingHint;
      return this;
    }

    public Builder delete(boolean delete) {
      this.delete = delete;
      return this;
    }
  }
}
