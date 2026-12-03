package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class MaskTypeInput {
  private String displayName;

  private String externalId;

  private String description;

  private List<String> dataTypes;

  private Integer precedence;

  public MaskTypeInput() {
  }

  public MaskTypeInput(String displayName, String externalId, String description,
      List<String> dataTypes, Integer precedence) {
    this.displayName = displayName;
    this.externalId = externalId;
    this.description = description;
    this.dataTypes = dataTypes;
    this.precedence = precedence;
  }

  public String getDisplayName() {
    return displayName;
  }

  public void setDisplayName(String displayName) {
    this.displayName = displayName;
  }

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public List<String> getDataTypes() {
    return dataTypes;
  }

  public void setDataTypes(List<String> dataTypes) {
    this.dataTypes = dataTypes;
  }

  public Integer getPrecedence() {
    return precedence;
  }

  public void setPrecedence(Integer precedence) {
    this.precedence = precedence;
  }

  @Override
  public String toString() {
    return "MaskTypeInput{displayName='" + displayName + "', externalId='" + externalId + "', description='" + description + "', dataTypes='" + dataTypes + "', precedence='" + precedence + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MaskTypeInput that = (MaskTypeInput) o;
    return Objects.equals(displayName, that.displayName) &&
        Objects.equals(externalId, that.externalId) &&
        Objects.equals(description, that.description) &&
        Objects.equals(dataTypes, that.dataTypes) &&
        Objects.equals(precedence, that.precedence);
  }

  @Override
  public int hashCode() {
    return Objects.hash(displayName, externalId, description, dataTypes, precedence);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String displayName;

    private String externalId;

    private String description;

    private List<String> dataTypes;

    private Integer precedence;

    public MaskTypeInput build() {
      MaskTypeInput result = new MaskTypeInput();
      result.displayName = this.displayName;
      result.externalId = this.externalId;
      result.description = this.description;
      result.dataTypes = this.dataTypes;
      result.precedence = this.precedence;
      return result;
    }

    public Builder displayName(String displayName) {
      this.displayName = displayName;
      return this;
    }

    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }

    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder dataTypes(List<String> dataTypes) {
      this.dataTypes = dataTypes;
      return this;
    }

    public Builder precedence(Integer precedence) {
      this.precedence = precedence;
      return this;
    }
  }
}
