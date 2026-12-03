package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class SetOAuthClientConfigurationInput {
  private String dataSourceId;

  private String clientId;

  /**
   * Required on the first configuration. Omit it to keep the stored client secret.
   */
  private String clientSecret;

  /**
   * Values for the client parameters declared by the connector's OAuth definition.
   */
  private List<SyncParameterValueInput> parameters;

  public SetOAuthClientConfigurationInput() {
  }

  public SetOAuthClientConfigurationInput(String dataSourceId, String clientId, String clientSecret,
      List<SyncParameterValueInput> parameters) {
    this.dataSourceId = dataSourceId;
    this.clientId = clientId;
    this.clientSecret = clientSecret;
    this.parameters = parameters;
  }

  public String getDataSourceId() {
    return dataSourceId;
  }

  public void setDataSourceId(String dataSourceId) {
    this.dataSourceId = dataSourceId;
  }

  public String getClientId() {
    return clientId;
  }

  public void setClientId(String clientId) {
    this.clientId = clientId;
  }

  /**
   * Required on the first configuration. Omit it to keep the stored client secret.
   */
  public String getClientSecret() {
    return clientSecret;
  }

  public void setClientSecret(String clientSecret) {
    this.clientSecret = clientSecret;
  }

  /**
   * Values for the client parameters declared by the connector's OAuth definition.
   */
  public List<SyncParameterValueInput> getParameters() {
    return parameters;
  }

  public void setParameters(List<SyncParameterValueInput> parameters) {
    this.parameters = parameters;
  }

  @Override
  public String toString() {
    return "SetOAuthClientConfigurationInput{dataSourceId='" + dataSourceId + "', clientId='" + clientId + "', clientSecret='" + clientSecret + "', parameters='" + parameters + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SetOAuthClientConfigurationInput that = (SetOAuthClientConfigurationInput) o;
    return Objects.equals(dataSourceId, that.dataSourceId) &&
        Objects.equals(clientId, that.clientId) &&
        Objects.equals(clientSecret, that.clientSecret) &&
        Objects.equals(parameters, that.parameters);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSourceId, clientId, clientSecret, parameters);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String dataSourceId;

    private String clientId;

    /**
     * Required on the first configuration. Omit it to keep the stored client secret.
     */
    private String clientSecret;

    /**
     * Values for the client parameters declared by the connector's OAuth definition.
     */
    private List<SyncParameterValueInput> parameters;

    public SetOAuthClientConfigurationInput build() {
      SetOAuthClientConfigurationInput result = new SetOAuthClientConfigurationInput();
      result.dataSourceId = this.dataSourceId;
      result.clientId = this.clientId;
      result.clientSecret = this.clientSecret;
      result.parameters = this.parameters;
      return result;
    }

    public Builder dataSourceId(String dataSourceId) {
      this.dataSourceId = dataSourceId;
      return this;
    }

    public Builder clientId(String clientId) {
      this.clientId = clientId;
      return this;
    }

    /**
     * Required on the first configuration. Omit it to keep the stored client secret.
     */
    public Builder clientSecret(String clientSecret) {
      this.clientSecret = clientSecret;
      return this;
    }

    /**
     * Values for the client parameters declared by the connector's OAuth definition.
     */
    public Builder parameters(List<SyncParameterValueInput> parameters) {
      this.parameters = parameters;
      return this;
    }
  }
}
