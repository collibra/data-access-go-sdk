package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class ParameterDefinitionInput {
  private ParameterType type;

  private String key;

  private String displayName;

  private String description;

  private ParameterDataType dataType;

  private Boolean required;

  private ParameterSource source;

  private Object defaultValue;

  private List<ParameterDefinitionInput> parameters;

  private boolean isAdvanced = false;

  private String placeHolder;

  private List<Object> validations;

  private String minimumDGCVersion;

  private boolean deprecated = false;

  private String deprecationMessage;

  public ParameterDefinitionInput() {
  }

  public ParameterDefinitionInput(ParameterType type, String key, String displayName,
      String description, ParameterDataType dataType, Boolean required, ParameterSource source,
      Object defaultValue, List<ParameterDefinitionInput> parameters, boolean isAdvanced,
      String placeHolder, List<Object> validations, String minimumDGCVersion, boolean deprecated,
      String deprecationMessage) {
    this.type = type;
    this.key = key;
    this.displayName = displayName;
    this.description = description;
    this.dataType = dataType;
    this.required = required;
    this.source = source;
    this.defaultValue = defaultValue;
    this.parameters = parameters;
    this.isAdvanced = isAdvanced;
    this.placeHolder = placeHolder;
    this.validations = validations;
    this.minimumDGCVersion = minimumDGCVersion;
    this.deprecated = deprecated;
    this.deprecationMessage = deprecationMessage;
  }

  public ParameterType getType() {
    return type;
  }

  public void setType(ParameterType type) {
    this.type = type;
  }

  public String getKey() {
    return key;
  }

  public void setKey(String key) {
    this.key = key;
  }

  public String getDisplayName() {
    return displayName;
  }

  public void setDisplayName(String displayName) {
    this.displayName = displayName;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public ParameterDataType getDataType() {
    return dataType;
  }

  public void setDataType(ParameterDataType dataType) {
    this.dataType = dataType;
  }

  public Boolean getRequired() {
    return required;
  }

  public void setRequired(Boolean required) {
    this.required = required;
  }

  public ParameterSource getSource() {
    return source;
  }

  public void setSource(ParameterSource source) {
    this.source = source;
  }

  public Object getDefaultValue() {
    return defaultValue;
  }

  public void setDefaultValue(Object defaultValue) {
    this.defaultValue = defaultValue;
  }

  public List<ParameterDefinitionInput> getParameters() {
    return parameters;
  }

  public void setParameters(List<ParameterDefinitionInput> parameters) {
    this.parameters = parameters;
  }

  public boolean getIsAdvanced() {
    return isAdvanced;
  }

  public void setIsAdvanced(boolean isAdvanced) {
    this.isAdvanced = isAdvanced;
  }

  public String getPlaceHolder() {
    return placeHolder;
  }

  public void setPlaceHolder(String placeHolder) {
    this.placeHolder = placeHolder;
  }

  public List<Object> getValidations() {
    return validations;
  }

  public void setValidations(List<Object> validations) {
    this.validations = validations;
  }

  public String getMinimumDGCVersion() {
    return minimumDGCVersion;
  }

  public void setMinimumDGCVersion(String minimumDGCVersion) {
    this.minimumDGCVersion = minimumDGCVersion;
  }

  public boolean getDeprecated() {
    return deprecated;
  }

  public void setDeprecated(boolean deprecated) {
    this.deprecated = deprecated;
  }

  public String getDeprecationMessage() {
    return deprecationMessage;
  }

  public void setDeprecationMessage(String deprecationMessage) {
    this.deprecationMessage = deprecationMessage;
  }

  @Override
  public String toString() {
    return "ParameterDefinitionInput{type='" + type + "', key='" + key + "', displayName='" + displayName + "', description='" + description + "', dataType='" + dataType + "', required='" + required + "', source='" + source + "', defaultValue='" + defaultValue + "', parameters='" + parameters + "', isAdvanced='" + isAdvanced + "', placeHolder='" + placeHolder + "', validations='" + validations + "', minimumDGCVersion='" + minimumDGCVersion + "', deprecated='" + deprecated + "', deprecationMessage='" + deprecationMessage + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ParameterDefinitionInput that = (ParameterDefinitionInput) o;
    return Objects.equals(type, that.type) &&
        Objects.equals(key, that.key) &&
        Objects.equals(displayName, that.displayName) &&
        Objects.equals(description, that.description) &&
        Objects.equals(dataType, that.dataType) &&
        Objects.equals(required, that.required) &&
        Objects.equals(source, that.source) &&
        Objects.equals(defaultValue, that.defaultValue) &&
        Objects.equals(parameters, that.parameters) &&
        isAdvanced == that.isAdvanced &&
        Objects.equals(placeHolder, that.placeHolder) &&
        Objects.equals(validations, that.validations) &&
        Objects.equals(minimumDGCVersion, that.minimumDGCVersion) &&
        deprecated == that.deprecated &&
        Objects.equals(deprecationMessage, that.deprecationMessage);
  }

  @Override
  public int hashCode() {
    return Objects.hash(type, key, displayName, description, dataType, required, source, defaultValue, parameters, isAdvanced, placeHolder, validations, minimumDGCVersion, deprecated, deprecationMessage);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private ParameterType type;

    private String key;

    private String displayName;

    private String description;

    private ParameterDataType dataType;

    private Boolean required;

    private ParameterSource source;

    private Object defaultValue;

    private List<ParameterDefinitionInput> parameters;

    private boolean isAdvanced = false;

    private String placeHolder;

    private List<Object> validations;

    private String minimumDGCVersion;

    private boolean deprecated = false;

    private String deprecationMessage;

    public ParameterDefinitionInput build() {
      ParameterDefinitionInput result = new ParameterDefinitionInput();
      result.type = this.type;
      result.key = this.key;
      result.displayName = this.displayName;
      result.description = this.description;
      result.dataType = this.dataType;
      result.required = this.required;
      result.source = this.source;
      result.defaultValue = this.defaultValue;
      result.parameters = this.parameters;
      result.isAdvanced = this.isAdvanced;
      result.placeHolder = this.placeHolder;
      result.validations = this.validations;
      result.minimumDGCVersion = this.minimumDGCVersion;
      result.deprecated = this.deprecated;
      result.deprecationMessage = this.deprecationMessage;
      return result;
    }

    public Builder type(ParameterType type) {
      this.type = type;
      return this;
    }

    public Builder key(String key) {
      this.key = key;
      return this;
    }

    public Builder displayName(String displayName) {
      this.displayName = displayName;
      return this;
    }

    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder dataType(ParameterDataType dataType) {
      this.dataType = dataType;
      return this;
    }

    public Builder required(Boolean required) {
      this.required = required;
      return this;
    }

    public Builder source(ParameterSource source) {
      this.source = source;
      return this;
    }

    public Builder defaultValue(Object defaultValue) {
      this.defaultValue = defaultValue;
      return this;
    }

    public Builder parameters(List<ParameterDefinitionInput> parameters) {
      this.parameters = parameters;
      return this;
    }

    public Builder isAdvanced(boolean isAdvanced) {
      this.isAdvanced = isAdvanced;
      return this;
    }

    public Builder placeHolder(String placeHolder) {
      this.placeHolder = placeHolder;
      return this;
    }

    public Builder validations(List<Object> validations) {
      this.validations = validations;
      return this;
    }

    public Builder minimumDGCVersion(String minimumDGCVersion) {
      this.minimumDGCVersion = minimumDGCVersion;
      return this;
    }

    public Builder deprecated(boolean deprecated) {
      this.deprecated = deprecated;
      return this;
    }

    public Builder deprecationMessage(String deprecationMessage) {
      this.deprecationMessage = deprecationMessage;
      return this;
    }
  }
}
