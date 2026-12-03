package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ExportRowFilterTableReference {
  private String id;

  private ExportDataObjectReference table;

  private String externalId;

  public ExportRowFilterTableReference() {
  }

  public ExportRowFilterTableReference(String id, ExportDataObjectReference table,
      String externalId) {
    this.id = id;
    this.table = table;
    this.externalId = externalId;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public ExportDataObjectReference getTable() {
    return table;
  }

  public void setTable(ExportDataObjectReference table) {
    this.table = table;
  }

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  @Override
  public String toString() {
    return "ExportRowFilterTableReference{id='" + id + "', table='" + table + "', externalId='" + externalId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportRowFilterTableReference that = (ExportRowFilterTableReference) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(table, that.table) &&
        Objects.equals(externalId, that.externalId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, table, externalId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private ExportDataObjectReference table;

    private String externalId;

    public ExportRowFilterTableReference build() {
      ExportRowFilterTableReference result = new ExportRowFilterTableReference();
      result.id = this.id;
      result.table = this.table;
      result.externalId = this.externalId;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder table(ExportDataObjectReference table) {
      this.table = table;
      return this;
    }

    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }
  }
}
