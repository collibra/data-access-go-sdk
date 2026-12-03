package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class OAuthDefinitionInput {
  /**
   * Authorize endpoint. May contain {client-parameter-key} placeholders.
   */
  private String authorizationUrl;

  /**
   * Token endpoint. May contain {client-parameter-key} placeholders.
   */
  private String tokenUrl;

  private List<String> scopes;

  /**
   * Extra static query parameters for the authorize request, e.g. prompt=select_account.
   */
  private List<OAuthAuthorizationParameterInput> authorizationParameters;

  /**
   * Extra non-secret OAuth app settings entered in Data Access. Client ID and secret are implicit.
   */
  private List<ParameterDefinitionInput> clientParameters;

  /**
   * Key of the connection parameter that receives the minted access token.
   */
  private String accessTokenParameter;

  public OAuthDefinitionInput() {
  }

  public OAuthDefinitionInput(String authorizationUrl, String tokenUrl, List<String> scopes,
      List<OAuthAuthorizationParameterInput> authorizationParameters,
      List<ParameterDefinitionInput> clientParameters, String accessTokenParameter) {
    this.authorizationUrl = authorizationUrl;
    this.tokenUrl = tokenUrl;
    this.scopes = scopes;
    this.authorizationParameters = authorizationParameters;
    this.clientParameters = clientParameters;
    this.accessTokenParameter = accessTokenParameter;
  }

  /**
   * Authorize endpoint. May contain {client-parameter-key} placeholders.
   */
  public String getAuthorizationUrl() {
    return authorizationUrl;
  }

  public void setAuthorizationUrl(String authorizationUrl) {
    this.authorizationUrl = authorizationUrl;
  }

  /**
   * Token endpoint. May contain {client-parameter-key} placeholders.
   */
  public String getTokenUrl() {
    return tokenUrl;
  }

  public void setTokenUrl(String tokenUrl) {
    this.tokenUrl = tokenUrl;
  }

  public List<String> getScopes() {
    return scopes;
  }

  public void setScopes(List<String> scopes) {
    this.scopes = scopes;
  }

  /**
   * Extra static query parameters for the authorize request, e.g. prompt=select_account.
   */
  public List<OAuthAuthorizationParameterInput> getAuthorizationParameters() {
    return authorizationParameters;
  }

  public void setAuthorizationParameters(
      List<OAuthAuthorizationParameterInput> authorizationParameters) {
    this.authorizationParameters = authorizationParameters;
  }

  /**
   * Extra non-secret OAuth app settings entered in Data Access. Client ID and secret are implicit.
   */
  public List<ParameterDefinitionInput> getClientParameters() {
    return clientParameters;
  }

  public void setClientParameters(List<ParameterDefinitionInput> clientParameters) {
    this.clientParameters = clientParameters;
  }

  /**
   * Key of the connection parameter that receives the minted access token.
   */
  public String getAccessTokenParameter() {
    return accessTokenParameter;
  }

  public void setAccessTokenParameter(String accessTokenParameter) {
    this.accessTokenParameter = accessTokenParameter;
  }

  @Override
  public String toString() {
    return "OAuthDefinitionInput{authorizationUrl='" + authorizationUrl + "', tokenUrl='" + tokenUrl + "', scopes='" + scopes + "', authorizationParameters='" + authorizationParameters + "', clientParameters='" + clientParameters + "', accessTokenParameter='" + accessTokenParameter + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    OAuthDefinitionInput that = (OAuthDefinitionInput) o;
    return Objects.equals(authorizationUrl, that.authorizationUrl) &&
        Objects.equals(tokenUrl, that.tokenUrl) &&
        Objects.equals(scopes, that.scopes) &&
        Objects.equals(authorizationParameters, that.authorizationParameters) &&
        Objects.equals(clientParameters, that.clientParameters) &&
        Objects.equals(accessTokenParameter, that.accessTokenParameter);
  }

  @Override
  public int hashCode() {
    return Objects.hash(authorizationUrl, tokenUrl, scopes, authorizationParameters, clientParameters, accessTokenParameter);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Authorize endpoint. May contain {client-parameter-key} placeholders.
     */
    private String authorizationUrl;

    /**
     * Token endpoint. May contain {client-parameter-key} placeholders.
     */
    private String tokenUrl;

    private List<String> scopes;

    /**
     * Extra static query parameters for the authorize request, e.g. prompt=select_account.
     */
    private List<OAuthAuthorizationParameterInput> authorizationParameters;

    /**
     * Extra non-secret OAuth app settings entered in Data Access. Client ID and secret are implicit.
     */
    private List<ParameterDefinitionInput> clientParameters;

    /**
     * Key of the connection parameter that receives the minted access token.
     */
    private String accessTokenParameter;

    public OAuthDefinitionInput build() {
      OAuthDefinitionInput result = new OAuthDefinitionInput();
      result.authorizationUrl = this.authorizationUrl;
      result.tokenUrl = this.tokenUrl;
      result.scopes = this.scopes;
      result.authorizationParameters = this.authorizationParameters;
      result.clientParameters = this.clientParameters;
      result.accessTokenParameter = this.accessTokenParameter;
      return result;
    }

    /**
     * Authorize endpoint. May contain {client-parameter-key} placeholders.
     */
    public Builder authorizationUrl(String authorizationUrl) {
      this.authorizationUrl = authorizationUrl;
      return this;
    }

    /**
     * Token endpoint. May contain {client-parameter-key} placeholders.
     */
    public Builder tokenUrl(String tokenUrl) {
      this.tokenUrl = tokenUrl;
      return this;
    }

    public Builder scopes(List<String> scopes) {
      this.scopes = scopes;
      return this;
    }

    /**
     * Extra static query parameters for the authorize request, e.g. prompt=select_account.
     */
    public Builder authorizationParameters(
        List<OAuthAuthorizationParameterInput> authorizationParameters) {
      this.authorizationParameters = authorizationParameters;
      return this;
    }

    /**
     * Extra non-secret OAuth app settings entered in Data Access. Client ID and secret are implicit.
     */
    public Builder clientParameters(List<ParameterDefinitionInput> clientParameters) {
      this.clientParameters = clientParameters;
      return this;
    }

    /**
     * Key of the connection parameter that receives the minted access token.
     */
    public Builder accessTokenParameter(String accessTokenParameter) {
      this.accessTokenParameter = accessTokenParameter;
      return this;
    }
  }
}
