package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ExportMaskDetails {
  private String id;

  private String name;

  private String description;

  private String namingHint;

  private boolean deleted;

  private String type;

  public ExportMaskDetails() {
  }

  public ExportMaskDetails(String id, String name, String description, String namingHint,
      boolean deleted, String type) {
    this.id = id;
    this.name = name;
    this.description = description;
    this.namingHint = namingHint;
    this.deleted = deleted;
    this.type = type;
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

  public boolean getDeleted() {
    return deleted;
  }

  public void setDeleted(boolean deleted) {
    this.deleted = deleted;
  }

  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  @Override
  public String toString() {
    return "ExportMaskDetails{id='" + id + "', name='" + name + "', description='" + description + "', namingHint='" + namingHint + "', deleted='" + deleted + "', type='" + type + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportMaskDetails that = (ExportMaskDetails) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(namingHint, that.namingHint) &&
        deleted == that.deleted &&
        Objects.equals(type, that.type);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, description, namingHint, deleted, type);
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

    private boolean deleted;

    private String type;

    public ExportMaskDetails build() {
      ExportMaskDetails result = new ExportMaskDetails();
      result.id = this.id;
      result.name = this.name;
      result.description = this.description;
      result.namingHint = this.namingHint;
      result.deleted = this.deleted;
      result.type = this.type;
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

    public Builder deleted(boolean deleted) {
      this.deleted = deleted;
      return this;
    }

    public Builder type(String type) {
      this.type = type;
      return this;
    }
  }
}
