package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class ShareMetadataInput {
  private List<String> applicableTypes;

  private String commonParentType;

  private String dataSourceShareIdentifier;

  public ShareMetadataInput() {
  }

  public ShareMetadataInput(List<String> applicableTypes, String commonParentType,
      String dataSourceShareIdentifier) {
    this.applicableTypes = applicableTypes;
    this.commonParentType = commonParentType;
    this.dataSourceShareIdentifier = dataSourceShareIdentifier;
  }

  public List<String> getApplicableTypes() {
    return applicableTypes;
  }

  public void setApplicableTypes(List<String> applicableTypes) {
    this.applicableTypes = applicableTypes;
  }

  public String getCommonParentType() {
    return commonParentType;
  }

  public void setCommonParentType(String commonParentType) {
    this.commonParentType = commonParentType;
  }

  public String getDataSourceShareIdentifier() {
    return dataSourceShareIdentifier;
  }

  public void setDataSourceShareIdentifier(String dataSourceShareIdentifier) {
    this.dataSourceShareIdentifier = dataSourceShareIdentifier;
  }

  @Override
  public String toString() {
    return "ShareMetadataInput{applicableTypes='" + applicableTypes + "', commonParentType='" + commonParentType + "', dataSourceShareIdentifier='" + dataSourceShareIdentifier + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ShareMetadataInput that = (ShareMetadataInput) o;
    return Objects.equals(applicableTypes, that.applicableTypes) &&
        Objects.equals(commonParentType, that.commonParentType) &&
        Objects.equals(dataSourceShareIdentifier, that.dataSourceShareIdentifier);
  }

  @Override
  public int hashCode() {
    return Objects.hash(applicableTypes, commonParentType, dataSourceShareIdentifier);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> applicableTypes;

    private String commonParentType;

    private String dataSourceShareIdentifier;

    public ShareMetadataInput build() {
      ShareMetadataInput result = new ShareMetadataInput();
      result.applicableTypes = this.applicableTypes;
      result.commonParentType = this.commonParentType;
      result.dataSourceShareIdentifier = this.dataSourceShareIdentifier;
      return result;
    }

    public Builder applicableTypes(List<String> applicableTypes) {
      this.applicableTypes = applicableTypes;
      return this;
    }

    public Builder commonParentType(String commonParentType) {
      this.commonParentType = commonParentType;
      return this;
    }

    public Builder dataSourceShareIdentifier(String dataSourceShareIdentifier) {
      this.dataSourceShareIdentifier = dataSourceShareIdentifier;
      return this;
    }
  }
}
