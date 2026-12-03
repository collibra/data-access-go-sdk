package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * The columns of one table that made a WHAT ABAC rule match it, empty for a table the rule did not match.
 */
@Generated
public class WhatAbacMatchedColumns {
  private String dataObjectId;

  private List<DataObject> columns;

  public WhatAbacMatchedColumns() {
  }

  public WhatAbacMatchedColumns(String dataObjectId, List<DataObject> columns) {
    this.dataObjectId = dataObjectId;
    this.columns = columns;
  }

  public String getDataObjectId() {
    return dataObjectId;
  }

  public void setDataObjectId(String dataObjectId) {
    this.dataObjectId = dataObjectId;
  }

  public List<DataObject> getColumns() {
    return columns;
  }

  public void setColumns(List<DataObject> columns) {
    this.columns = columns;
  }

  @Override
  public String toString() {
    return "WhatAbacMatchedColumns{dataObjectId='" + dataObjectId + "', columns='" + columns + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhatAbacMatchedColumns that = (WhatAbacMatchedColumns) o;
    return Objects.equals(dataObjectId, that.dataObjectId) &&
        Objects.equals(columns, that.columns);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObjectId, columns);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataObjectId;

    private List<DataObject> columns;

    public WhatAbacMatchedColumns build() {
      WhatAbacMatchedColumns result = new WhatAbacMatchedColumns();
      result.dataObjectId = this.dataObjectId;
      result.columns = this.columns;
      return result;
    }

    public Builder dataObjectId(String dataObjectId) {
      this.dataObjectId = dataObjectId;
      return this;
    }

    public Builder columns(List<DataObject> columns) {
      this.columns = columns;
      return this;
    }
  }
}
