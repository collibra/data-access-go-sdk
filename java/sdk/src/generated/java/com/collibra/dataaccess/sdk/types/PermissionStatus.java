package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

@Generated
public enum PermissionStatus {
  GRANTED,

  MISSING,

  /**
   * Could not be determined; treated as non-blocking.
   */
  UNKNOWN,

  /**
   * Not needed for this configuration.
   */
  NOT_REQUIRED
}
