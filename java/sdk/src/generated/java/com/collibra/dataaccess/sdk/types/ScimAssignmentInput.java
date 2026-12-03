package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ScimAssignmentInput {
  private String dataSourceId;

  private String actualName;

  public ScimAssignmentInput() {
  }

  public ScimAssignmentInput(String dataSourceId, String actualName) {
    this.dataSourceId = dataSourceId;
    this.actualName = actualName;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public String getActualName() {
    return actualName;
  }

  public void setActualName(String actualName) {
    this.actualName = actualName;
  }

  @Override
  public String toString() {
    return "ScimAssignmentInput{dataSourceId='" + dataSourceId + "', actualName='" + actualName + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ScimAssignmentInput that = (ScimAssignmentInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(actualName, that.actualName);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, actualName);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private String actualName;

    public ScimAssignmentInput build() {
      ScimAssignmentInput result = new ScimAssignmentInput();
      result.dataSourceId = this.dataSourceId;
      result.actualName = this.actualName;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder actualName(String actualName) {
      this.actualName = actualName;
      return this;
    }
  }
}
