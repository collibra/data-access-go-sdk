package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * The delegated OAuth credential a data source's sync jobs get their access token from.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class OAuthCredential implements OAuthCredentialResult {
  private OAuthCredentialStatus status;

  /**
   * The client ID of the OAuth app. The client secret is never returned.
   */
  private String clientId;

  /**
   * The stored values of the client parameters declared by the connector's OAuth definition, one entry per leaf path.
   */
  private List<SyncParameterValue> clientParameters;

  /**
   * The signed-in account, from the id_token's preferred_username, email or sub claim. Null when the identity provider returned no id_token.
   */
  private String accountName;

  /**
   * The user who last connected the credential.
   */
  private User connectedBy;

  private Instant connectedAt;

  /**
   * The last time a sync job received a freshly minted access token.
   */
  private Instant lastRefreshedAt;

  /**
   * The error code of the last failed token refresh, e.g. invalid_grant. Null after a successful refresh.
   */
  private String lastError;

  public OAuthCredential() {
  }

  public OAuthCredential(OAuthCredentialStatus status, String clientId,
      List<SyncParameterValue> clientParameters, String accountName, User connectedBy,
      Instant connectedAt, Instant lastRefreshedAt, String lastError) {
    this.status = status;
    this.clientId = clientId;
    this.clientParameters = clientParameters;
    this.accountName = accountName;
    this.connectedBy = connectedBy;
    this.connectedAt = connectedAt;
    this.lastRefreshedAt = lastRefreshedAt;
    this.lastError = lastError;
  }

  public OAuthCredentialStatus getStatus() {
    return status;
  }

  public void setStatus(OAuthCredentialStatus status) {
    this.status = status;
  }

  /**
   * The client ID of the OAuth app. The client secret is never returned.
   */
  public String getClientId() {
    return clientId;
  }

  public void setClientId(String clientId) {
    this.clientId = clientId;
  }

  /**
   * The stored values of the client parameters declared by the connector's OAuth definition, one entry per leaf path.
   */
  public List<SyncParameterValue> getClientParameters() {
    return clientParameters;
  }

  public void setClientParameters(List<SyncParameterValue> clientParameters) {
    this.clientParameters = clientParameters;
  }

  /**
   * The signed-in account, from the id_token's preferred_username, email or sub claim. Null when the identity provider returned no id_token.
   */
  public String getAccountName() {
    return accountName;
  }

  public void setAccountName(String accountName) {
    this.accountName = accountName;
  }

  /**
   * The user who last connected the credential.
   */
  public User getConnectedBy() {
    return connectedBy;
  }

  public void setConnectedBy(User connectedBy) {
    this.connectedBy = connectedBy;
  }

  public Instant getConnectedAt() {
    return connectedAt;
  }

  public void setConnectedAt(Instant connectedAt) {
    this.connectedAt = connectedAt;
  }

  /**
   * The last time a sync job received a freshly minted access token.
   */
  public Instant getLastRefreshedAt() {
    return lastRefreshedAt;
  }

  public void setLastRefreshedAt(Instant lastRefreshedAt) {
    this.lastRefreshedAt = lastRefreshedAt;
  }

  /**
   * The error code of the last failed token refresh, e.g. invalid_grant. Null after a successful refresh.
   */
  public String getLastError() {
    return lastError;
  }

  public void setLastError(String lastError) {
    this.lastError = lastError;
  }

  @Override
  public String toString() {
    return "OAuthCredential{status='" + status + "', clientId='" + clientId + "', clientParameters='" + clientParameters + "', accountName='" + accountName + "', connectedBy='" + connectedBy + "', connectedAt='" + connectedAt + "', lastRefreshedAt='" + lastRefreshedAt + "', lastError='" + lastError + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    OAuthCredential that = (OAuthCredential) o;
    return Objects.equals(status, that.status) &&
        Objects.equals(clientId, that.clientId) &&
        Objects.equals(clientParameters, that.clientParameters) &&
        Objects.equals(accountName, that.accountName) &&
        Objects.equals(connectedBy, that.connectedBy) &&
        Objects.equals(connectedAt, that.connectedAt) &&
        Objects.equals(lastRefreshedAt, that.lastRefreshedAt) &&
        Objects.equals(lastError, that.lastError);
  }

  @Override
  public int hashCode() {
    return Objects.hash(status, clientId, clientParameters, accountName, connectedBy, connectedAt, lastRefreshedAt, lastError);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private OAuthCredentialStatus status;

    /**
     * The client ID of the OAuth app. The client secret is never returned.
     */
    private String clientId;

    /**
     * The stored values of the client parameters declared by the connector's OAuth definition, one entry per leaf path.
     */
    private List<SyncParameterValue> clientParameters;

    /**
     * The signed-in account, from the id_token's preferred_username, email or sub claim. Null when the identity provider returned no id_token.
     */
    private String accountName;

    /**
     * The user who last connected the credential.
     */
    private User connectedBy;

    private Instant connectedAt;

    /**
     * The last time a sync job received a freshly minted access token.
     */
    private Instant lastRefreshedAt;

    /**
     * The error code of the last failed token refresh, e.g. invalid_grant. Null after a successful refresh.
     */
    private String lastError;

    public OAuthCredential build() {
      OAuthCredential result = new OAuthCredential();
      result.status = this.status;
      result.clientId = this.clientId;
      result.clientParameters = this.clientParameters;
      result.accountName = this.accountName;
      result.connectedBy = this.connectedBy;
      result.connectedAt = this.connectedAt;
      result.lastRefreshedAt = this.lastRefreshedAt;
      result.lastError = this.lastError;
      return result;
    }

    public Builder status(OAuthCredentialStatus status) {
      this.status = status;
      return this;
    }

    /**
     * The client ID of the OAuth app. The client secret is never returned.
     */
    public Builder clientId(String clientId) {
      this.clientId = clientId;
      return this;
    }

    /**
     * The stored values of the client parameters declared by the connector's OAuth definition, one entry per leaf path.
     */
    public Builder clientParameters(List<SyncParameterValue> clientParameters) {
      this.clientParameters = clientParameters;
      return this;
    }

    /**
     * The signed-in account, from the id_token's preferred_username, email or sub claim. Null when the identity provider returned no id_token.
     */
    public Builder accountName(String accountName) {
      this.accountName = accountName;
      return this;
    }

    /**
     * The user who last connected the credential.
     */
    public Builder connectedBy(User connectedBy) {
      this.connectedBy = connectedBy;
      return this;
    }

    public Builder connectedAt(Instant connectedAt) {
      this.connectedAt = connectedAt;
      return this;
    }

    /**
     * The last time a sync job received a freshly minted access token.
     */
    public Builder lastRefreshedAt(Instant lastRefreshedAt) {
      this.lastRefreshedAt = lastRefreshedAt;
      return this;
    }

    /**
     * The error code of the last failed token refresh, e.g. invalid_grant. Null after a successful refresh.
     */
    public Builder lastError(String lastError) {
      this.lastError = lastError;
      return this;
    }
  }
}
