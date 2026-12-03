package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class SyncParameterValuesInput {
  private String dataSourceId;

  private List<SyncParameterValueInput> values;

  public SyncParameterValuesInput() {
  }

  public SyncParameterValuesInput(String dataSourceId, List<SyncParameterValueInput> values) {
    this.dataSourceId = dataSourceId;
    this.values = values;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public List<SyncParameterValueInput> getValues() {
    return values;
  }

  public void setValues(List<SyncParameterValueInput> values) {
    this.values = values;
  }

  @Override
  public String toString() {
    return "SyncParameterValuesInput{dataSourceId='" + dataSourceId + "', values='" + values + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SyncParameterValuesInput that = (SyncParameterValuesInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(values, that.values);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, values);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private List<SyncParameterValueInput> values;

    public SyncParameterValuesInput build() {
      SyncParameterValuesInput result = new SyncParameterValuesInput();
      result.dataSourceId = this.dataSourceId;
      result.values = this.values;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder values(List<SyncParameterValueInput> values) {
      this.values = values;
      return this;
    }
  }
}
