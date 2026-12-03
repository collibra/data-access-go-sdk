package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class OAuthAuthorization implements OAuthAuthorizationResult {
  /**
   * The identity provider URL to open in a popup. It is valid for 10 minutes and can be completed once.
   */
  private String authorizeUrl;

  public OAuthAuthorization() {
  }

  public OAuthAuthorization(String authorizeUrl) {
    this.authorizeUrl = authorizeUrl;
  }

  /**
   * The identity provider URL to open in a popup. It is valid for 10 minutes and can be completed once.
   */
  public String getAuthorizeUrl() {
    return authorizeUrl;
  }

  public void setAuthorizeUrl(String authorizeUrl) {
    this.authorizeUrl = authorizeUrl;
  }

  @Override
  public String toString() {
    return "OAuthAuthorization{authorizeUrl='" + authorizeUrl + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    OAuthAuthorization that = (OAuthAuthorization) o;
    return Objects.equals(authorizeUrl, that.authorizeUrl);
  }

  @Override
  public int hashCode() {
    return Objects.hash(authorizeUrl);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The identity provider URL to open in a popup. It is valid for 10 minutes and can be completed once.
     */
    private String authorizeUrl;

    public OAuthAuthorization build() {
      OAuthAuthorization result = new OAuthAuthorization();
      result.authorizeUrl = this.authorizeUrl;
      return result;
    }

    /**
     * The identity provider URL to open in a popup. It is valid for 10 minutes and can be completed once.
     */
    public Builder authorizeUrl(String authorizeUrl) {
      this.authorizeUrl = authorizeUrl;
      return this;
    }
  }
}
