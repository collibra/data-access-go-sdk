package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class RootParameterDefinitionInput {
  private List<ParameterDefinitionInput> global;

  private List<ParameterDefinitionInput> connection;

  private List<ParameterDefinitionInput> dataObjectSync;

  private List<ParameterDefinitionInput> identitySync;

  private List<ParameterDefinitionInput> accessToTargetSync;

  private List<ParameterDefinitionInput> accessFromTargetSync;

  /**
   * Deprecated: no longer used, data usage sync is managed by the shared Data Usage Service. Accepted and ignored for backward compatibility.
   */
  private List<ParameterDefinitionInput> usageSync;

  /**
   * OAuth flow that mints the connector's access token. Null when the connector does not support delegated OAuth credentials.
   */
  private OAuthDefinitionInput oauth;

  public RootParameterDefinitionInput() {
  }

  public RootParameterDefinitionInput(List<ParameterDefinitionInput> global,
      List<ParameterDefinitionInput> connection, List<ParameterDefinitionInput> dataObjectSync,
      List<ParameterDefinitionInput> identitySync,
      List<ParameterDefinitionInput> accessToTargetSync,
      List<ParameterDefinitionInput> accessFromTargetSync, List<ParameterDefinitionInput> usageSync,
      OAuthDefinitionInput oauth) {
    this.global = global;
    this.connection = connection;
    this.dataObjectSync = dataObjectSync;
    this.identitySync = identitySync;
    this.accessToTargetSync = accessToTargetSync;
    this.accessFromTargetSync = accessFromTargetSync;
    this.usageSync = usageSync;
    this.oauth = oauth;
  }

  public List<ParameterDefinitionInput> getGlobal() {
    return global;
  }

  public void setGlobal(List<ParameterDefinitionInput> global) {
    this.global = global;
  }

  public List<ParameterDefinitionInput> getConnection() {
    return connection;
  }

  public void setConnection(List<ParameterDefinitionInput> connection) {
    this.connection = connection;
  }

  public List<ParameterDefinitionInput> getDataObjectSync() {
    return dataObjectSync;
  }

  public void setDataObjectSync(List<ParameterDefinitionInput> dataObjectSync) {
    this.dataObjectSync = dataObjectSync;
  }

  public List<ParameterDefinitionInput> getIdentitySync() {
    return identitySync;
  }

  public void setIdentitySync(List<ParameterDefinitionInput> identitySync) {
    this.identitySync = identitySync;
  }

  public List<ParameterDefinitionInput> getAccessToTargetSync() {
    return accessToTargetSync;
  }

  public void setAccessToTargetSync(List<ParameterDefinitionInput> accessToTargetSync) {
    this.accessToTargetSync = accessToTargetSync;
  }

  public List<ParameterDefinitionInput> getAccessFromTargetSync() {
    return accessFromTargetSync;
  }

  public void setAccessFromTargetSync(List<ParameterDefinitionInput> accessFromTargetSync) {
    this.accessFromTargetSync = accessFromTargetSync;
  }

  /**
   * Deprecated: no longer used, data usage sync is managed by the shared Data Usage Service. Accepted and ignored for backward compatibility.
   */
  public List<ParameterDefinitionInput> getUsageSync() {
    return usageSync;
  }

  public void setUsageSync(List<ParameterDefinitionInput> usageSync) {
    this.usageSync = usageSync;
  }

  /**
   * OAuth flow that mints the connector's access token. Null when the connector does not support delegated OAuth credentials.
   */
  public OAuthDefinitionInput getOauth() {
    return oauth;
  }

  public void setOauth(OAuthDefinitionInput oauth) {
    this.oauth = oauth;
  }

  @Override
  public String toString() {
    return "RootParameterDefinitionInput{global='" + global + "', connection='" + connection + "', dataObjectSync='" + dataObjectSync + "', identitySync='" + identitySync + "', accessToTargetSync='" + accessToTargetSync + "', accessFromTargetSync='" + accessFromTargetSync + "', usageSync='" + usageSync + "', oauth='" + oauth + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RootParameterDefinitionInput that = (RootParameterDefinitionInput) o;
    return Objects.equals(global, that.global) &&
        Objects.equals(connection, that.connection) &&
        Objects.equals(dataObjectSync, that.dataObjectSync) &&
        Objects.equals(identitySync, that.identitySync) &&
        Objects.equals(accessToTargetSync, that.accessToTargetSync) &&
        Objects.equals(accessFromTargetSync, that.accessFromTargetSync) &&
        Objects.equals(usageSync, that.usageSync) &&
        Objects.equals(oauth, that.oauth);
  }

  @Override
  public int hashCode() {
    return Objects.hash(global, connection, dataObjectSync, identitySync, accessToTargetSync, accessFromTargetSync, usageSync, oauth);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<ParameterDefinitionInput> global;

    private List<ParameterDefinitionInput> connection;

    private List<ParameterDefinitionInput> dataObjectSync;

    private List<ParameterDefinitionInput> identitySync;

    private List<ParameterDefinitionInput> accessToTargetSync;

    private List<ParameterDefinitionInput> accessFromTargetSync;

    /**
     * Deprecated: no longer used, data usage sync is managed by the shared Data Usage Service. Accepted and ignored for backward compatibility.
     */
    private List<ParameterDefinitionInput> usageSync;

    /**
     * OAuth flow that mints the connector's access token. Null when the connector does not support delegated OAuth credentials.
     */
    private OAuthDefinitionInput oauth;

    public RootParameterDefinitionInput build() {
      RootParameterDefinitionInput result = new RootParameterDefinitionInput();
      result.global = this.global;
      result.connection = this.connection;
      result.dataObjectSync = this.dataObjectSync;
      result.identitySync = this.identitySync;
      result.accessToTargetSync = this.accessToTargetSync;
      result.accessFromTargetSync = this.accessFromTargetSync;
      result.usageSync = this.usageSync;
      result.oauth = this.oauth;
      return result;
    }

    public Builder global(List<ParameterDefinitionInput> global) {
      this.global = global;
      return this;
    }

    public Builder connection(List<ParameterDefinitionInput> connection) {
      this.connection = connection;
      return this;
    }

    public Builder dataObjectSync(List<ParameterDefinitionInput> dataObjectSync) {
      this.dataObjectSync = dataObjectSync;
      return this;
    }

    public Builder identitySync(List<ParameterDefinitionInput> identitySync) {
      this.identitySync = identitySync;
      return this;
    }

    public Builder accessToTargetSync(List<ParameterDefinitionInput> accessToTargetSync) {
      this.accessToTargetSync = accessToTargetSync;
      return this;
    }

    public Builder accessFromTargetSync(List<ParameterDefinitionInput> accessFromTargetSync) {
      this.accessFromTargetSync = accessFromTargetSync;
      return this;
    }

    /**
     * Deprecated: no longer used, data usage sync is managed by the shared Data Usage Service. Accepted and ignored for backward compatibility.
     */
    public Builder usageSync(List<ParameterDefinitionInput> usageSync) {
      this.usageSync = usageSync;
      return this;
    }

    /**
     * OAuth flow that mints the connector's access token. Null when the connector does not support delegated OAuth credentials.
     */
    public Builder oauth(OAuthDefinitionInput oauth) {
      this.oauth = oauth;
      return this;
    }
  }
}
