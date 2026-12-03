package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * A column name present on every WHAT data object of an access control.
 */
@Generated
public class CommonWhatColumn {
  /**
   * The column name.
   */
  private String name;

  /**
   * The distinct base data types this column has across the WHAT data objects, lower-cased with any
   * precision stripped (`NUMBER(10,2)` and `NUMBER(12,4)` are both `number`). Empty when no data type
   * is recorded, one entry when every WHAT data object agrees, and more than one when they disagree —
   * the column is still returned in that case, so clients can warn rather than silently lose it.
   */
  private List<String> dataTypes;

  public CommonWhatColumn() {
  }

  public CommonWhatColumn(String name, List<String> dataTypes) {
    this.name = name;
    this.dataTypes = dataTypes;
  }

  /**
   * The column name.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The distinct base data types this column has across the WHAT data objects, lower-cased with any
   * precision stripped (`NUMBER(10,2)` and `NUMBER(12,4)` are both `number`). Empty when no data type
   * is recorded, one entry when every WHAT data object agrees, and more than one when they disagree —
   * the column is still returned in that case, so clients can warn rather than silently lose it.
   */
  public List<String> getDataTypes() {
    return dataTypes;
  }

  public void setDataTypes(List<String> dataTypes) {
    this.dataTypes = dataTypes;
  }

  @Override
  public String toString() {
    return "CommonWhatColumn{name='" + name + "', dataTypes='" + dataTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CommonWhatColumn that = (CommonWhatColumn) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(dataTypes, that.dataTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, dataTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The column name.
     */
    private String name;

    /**
     * The distinct base data types this column has across the WHAT data objects, lower-cased with any
     * precision stripped (`NUMBER(10,2)` and `NUMBER(12,4)` are both `number`). Empty when no data type
     * is recorded, one entry when every WHAT data object agrees, and more than one when they disagree —
     * the column is still returned in that case, so clients can warn rather than silently lose it.
     */
    private List<String> dataTypes;

    public CommonWhatColumn build() {
      CommonWhatColumn result = new CommonWhatColumn();
      result.name = this.name;
      result.dataTypes = this.dataTypes;
      return result;
    }

    /**
     * The column name.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The distinct base data types this column has across the WHAT data objects, lower-cased with any
     * precision stripped (`NUMBER(10,2)` and `NUMBER(12,4)` are both `number`). Empty when no data type
     * is recorded, one entry when every WHAT data object agrees, and more than one when they disagree —
     * the column is still returned in that case, so clients can warn rather than silently lose it.
     */
    public Builder dataTypes(List<String> dataTypes) {
      this.dataTypes = dataTypes;
      return this;
    }
  }
}
