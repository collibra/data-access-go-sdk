package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class ExportWhatItem {
  private ExportDataObjectReference dataObject;

  private List<String> permissions;

  public ExportWhatItem() {
  }

  public ExportWhatItem(ExportDataObjectReference dataObject, List<String> permissions) {
    this.dataObject = dataObject;
    this.permissions = permissions;
  }

  public ExportDataObjectReference getDataObject() {
    return dataObject;
  }

  public void setDataObject(ExportDataObjectReference dataObject) {
    this.dataObject = dataObject;
  }

  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  @Override
  public String toString() {
    return "ExportWhatItem{dataObject='" + dataObject + "', permissions='" + permissions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportWhatItem that = (ExportWhatItem) o;
    return Objects.equals(dataObject, that.dataObject) &&
        Objects.equals(permissions, that.permissions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObject, permissions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private ExportDataObjectReference dataObject;

    private List<String> permissions;

    public ExportWhatItem build() {
      ExportWhatItem result = new ExportWhatItem();
      result.dataObject = this.dataObject;
      result.permissions = this.permissions;
      return result;
    }

    public Builder dataObject(ExportDataObjectReference dataObject) {
      this.dataObject = dataObject;
      return this;
    }

    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }
  }
}
