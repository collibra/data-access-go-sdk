package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class EdgeSiteConnectorInfoInput {
  private String dataSourceType;

  private String agentVersion;

  private String connectorVersion;

  private List<String> supportedSyncMethods;

  private RootParameterDefinitionInput parameterDefinition;

  public EdgeSiteConnectorInfoInput() {
  }

  public EdgeSiteConnectorInfoInput(String dataSourceType, String agentVersion,
      String connectorVersion, List<String> supportedSyncMethods,
      RootParameterDefinitionInput parameterDefinition) {
    this.dataSourceType = dataSourceType;
    this.agentVersion = agentVersion;
    this.connectorVersion = connectorVersion;
    this.supportedSyncMethods = supportedSyncMethods;
    this.parameterDefinition = parameterDefinition;
  }

  public String getDataSourceType() {
    return dataSourceType;
  }

  public void setDataSourceType(String dataSourceType) {
    this.dataSourceType = dataSourceType;
  }

  public String getAgentVersion() {
    return agentVersion;
  }

  public void setAgentVersion(String agentVersion) {
    this.agentVersion = agentVersion;
  }

  public String getConnectorVersion() {
    return connectorVersion;
  }

  public void setConnectorVersion(String connectorVersion) {
    this.connectorVersion = connectorVersion;
  }

  public List<String> getSupportedSyncMethods() {
    return supportedSyncMethods;
  }

  public void setSupportedSyncMethods(List<String> supportedSyncMethods) {
    this.supportedSyncMethods = supportedSyncMethods;
  }

  public RootParameterDefinitionInput getParameterDefinition() {
    return parameterDefinition;
  }

  public void setParameterDefinition(RootParameterDefinitionInput parameterDefinition) {
    this.parameterDefinition = parameterDefinition;
  }

  @Override
  public String toString() {
    return "EdgeSiteConnectorInfoInput{dataSourceType='" + dataSourceType + "', agentVersion='" + agentVersion + "', connectorVersion='" + connectorVersion + "', supportedSyncMethods='" + supportedSyncMethods + "', parameterDefinition='" + parameterDefinition + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeSiteConnectorInfoInput that = (EdgeSiteConnectorInfoInput) o;
    return Objects.equals(dataSourceType, that.dataSourceType) &&
        Objects.equals(agentVersion, that.agentVersion) &&
        Objects.equals(connectorVersion, that.connectorVersion) &&
        Objects.equals(supportedSyncMethods, that.supportedSyncMethods) &&
        Objects.equals(parameterDefinition, that.parameterDefinition);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceType, agentVersion, connectorVersion, supportedSyncMethods, parameterDefinition);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceType;

    private String agentVersion;

    private String connectorVersion;

    private List<String> supportedSyncMethods;

    private RootParameterDefinitionInput parameterDefinition;

    public EdgeSiteConnectorInfoInput build() {
      EdgeSiteConnectorInfoInput result = new EdgeSiteConnectorInfoInput();
      result.dataSourceType = this.dataSourceType;
      result.agentVersion = this.agentVersion;
      result.connectorVersion = this.connectorVersion;
      result.supportedSyncMethods = this.supportedSyncMethods;
      result.parameterDefinition = this.parameterDefinition;
      return result;
    }

    public Builder dataSourceType(String dataSourceType) {
      this.dataSourceType = dataSourceType;
      return this;
    }

    public Builder agentVersion(String agentVersion) {
      this.agentVersion = agentVersion;
      return this;
    }

    public Builder connectorVersion(String connectorVersion) {
      this.connectorVersion = connectorVersion;
      return this;
    }

    public Builder supportedSyncMethods(List<String> supportedSyncMethods) {
      this.supportedSyncMethods = supportedSyncMethods;
      return this;
    }

    public Builder parameterDefinition(RootParameterDefinitionInput parameterDefinition) {
      this.parameterDefinition = parameterDefinition;
      return this;
    }
  }
}
