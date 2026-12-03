package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ExportColumnMaskReference {
  private String id;

  private ExportDataObjectReference column;

  private String externalId;

  public ExportColumnMaskReference() {
  }

  public ExportColumnMaskReference(String id, ExportDataObjectReference column, String externalId) {
    this.id = id;
    this.column = column;
    this.externalId = externalId;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public ExportDataObjectReference getColumn() {
    return column;
  }

  public void setColumn(ExportDataObjectReference column) {
    this.column = column;
  }

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  @Override
  public String toString() {
    return "ExportColumnMaskReference{id='" + id + "', column='" + column + "', externalId='" + externalId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportColumnMaskReference that = (ExportColumnMaskReference) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(column, that.column) &&
        Objects.equals(externalId, that.externalId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, column, externalId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private ExportDataObjectReference column;

    private String externalId;

    public ExportColumnMaskReference build() {
      ExportColumnMaskReference result = new ExportColumnMaskReference();
      result.id = this.id;
      result.column = this.column;
      result.externalId = this.externalId;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder column(ExportDataObjectReference column) {
      this.column = column;
      return this;
    }

    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }
  }
}
