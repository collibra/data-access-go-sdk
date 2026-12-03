package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible states an access control can be in.
 */
@Generated
public enum AccessControlState {
  /**
   * This access control is active and so will be synced to or from the underlying system.
   */
  Active,

  /**
   * This access control is not active and so will not be synced to the underlying system (removed if it was synced before).
   */
  Inactive,

  /**
   * This access control is deleted and, once synced to the underlying system, it will be automatically deleted with a 48 hour delay.
   */
  Deleted
}
