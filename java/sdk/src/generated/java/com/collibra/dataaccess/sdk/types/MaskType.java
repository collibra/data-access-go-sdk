package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * A single masking type.
 */
@Generated
public class MaskType {
  /**
   * The display name of the masking type.
   */
  private String displayName;

  /**
   * The IDof the masking type known by the connector.
   */
  private String externalId;

  /**
   * The description of the masking type.
   */
  private String description;

  /**
   * The list of data types on which this masking rule can be applied.
   */
  private List<String> dataTypes;

  /**
   * Determines precedence order between masking types so solve conflicts when multiple masking rules apply for a certain user on a certain column.
   */
  private Integer precedence;

  public MaskType() {
  }

  public MaskType(String displayName, String externalId, String description, List<String> dataTypes,
      Integer precedence) {
    this.displayName = displayName;
    this.externalId = externalId;
    this.description = description;
    this.dataTypes = dataTypes;
    this.precedence = precedence;
  }

  /**
   * The display name of the masking type.
   */
  public String getDisplayName() {
    return displayName;
  }

  public void setDisplayName(String displayName) {
    this.displayName = displayName;
  }

  /**
   * The IDof the masking type known by the connector.
   */
  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  /**
   * The description of the masking type.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * The list of data types on which this masking rule can be applied.
   */
  public List<String> getDataTypes() {
    return dataTypes;
  }

  public void setDataTypes(List<String> dataTypes) {
    this.dataTypes = dataTypes;
  }

  /**
   * Determines precedence order between masking types so solve conflicts when multiple masking rules apply for a certain user on a certain column.
   */
  public Integer getPrecedence() {
    return precedence;
  }

  public void setPrecedence(Integer precedence) {
    this.precedence = precedence;
  }

  @Override
  public String toString() {
    return "MaskType{displayName='" + displayName + "', externalId='" + externalId + "', description='" + description + "', dataTypes='" + dataTypes + "', precedence='" + precedence + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MaskType that = (MaskType) o;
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
    /**
     * The display name of the masking type.
     */
    private String displayName;

    /**
     * The IDof the masking type known by the connector.
     */
    private String externalId;

    /**
     * The description of the masking type.
     */
    private String description;

    /**
     * The list of data types on which this masking rule can be applied.
     */
    private List<String> dataTypes;

    /**
     * Determines precedence order between masking types so solve conflicts when multiple masking rules apply for a certain user on a certain column.
     */
    private Integer precedence;

    public MaskType build() {
      MaskType result = new MaskType();
      result.displayName = this.displayName;
      result.externalId = this.externalId;
      result.description = this.description;
      result.dataTypes = this.dataTypes;
      result.precedence = this.precedence;
      return result;
    }

    /**
     * The display name of the masking type.
     */
    public Builder displayName(String displayName) {
      this.displayName = displayName;
      return this;
    }

    /**
     * The IDof the masking type known by the connector.
     */
    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }

    /**
     * The description of the masking type.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * The list of data types on which this masking rule can be applied.
     */
    public Builder dataTypes(List<String> dataTypes) {
      this.dataTypes = dataTypes;
      return this;
    }

    /**
     * Determines precedence order between masking types so solve conflicts when multiple masking rules apply for a certain user on a certain column.
     */
    public Builder precedence(Integer precedence) {
      this.precedence = precedence;
      return this;
    }
  }
}
