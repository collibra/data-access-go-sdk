package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

@Generated
public enum OAuthCredentialStatus {
  Connected,

  /**
   * The account must sign in again, e.g. after a password reset, revoked sessions or a new Conditional Access requirement.
   */
  ReconnectRequired,

  /**
   * The identity provider rejected the client ID or secret. Update the client configuration.
   */
  ClientCredentialInvalid,

  /**
   * No account is connected.
   */
  Disconnected
}
