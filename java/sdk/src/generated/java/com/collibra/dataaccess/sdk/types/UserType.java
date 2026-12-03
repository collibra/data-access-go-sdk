package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible user types.
 */
@Generated
public enum UserType {
  Human,

  Machine,

  /**
   * An internal DGC system account. Excluded from user lists and search by default.
   */
  System,

  /**
   * An AI agent acting on behalf of users within its delegation boundary.
   */
  Agent
}
