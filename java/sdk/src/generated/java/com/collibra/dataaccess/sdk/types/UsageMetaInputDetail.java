package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class UsageMetaInputDetail {
  private String name;

  private List<String> dataObjectTypes;

  public UsageMetaInputDetail() {
  }

  public UsageMetaInputDetail(String name, List<String> dataObjectTypes) {
    this.name = name;
    this.dataObjectTypes = dataObjectTypes;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public List<String> getDataObjectTypes() {
    return dataObjectTypes;
  }

  public void setDataObjectTypes(List<String> dataObjectTypes) {
    this.dataObjectTypes = dataObjectTypes;
  }

  @Override
  public String toString() {
    return "UsageMetaInputDetail{name='" + name + "', dataObjectTypes='" + dataObjectTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UsageMetaInputDetail that = (UsageMetaInputDetail) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(dataObjectTypes, that.dataObjectTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, dataObjectTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String name;

    private List<String> dataObjectTypes;

    public UsageMetaInputDetail build() {
      UsageMetaInputDetail result = new UsageMetaInputDetail();
      result.name = this.name;
      result.dataObjectTypes = this.dataObjectTypes;
      return result;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder dataObjectTypes(List<String> dataObjectTypes) {
      this.dataObjectTypes = dataObjectTypes;
      return this;
    }
  }
}
