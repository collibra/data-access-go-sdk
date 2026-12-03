package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible values for the type of a WHO item.
 */
@Generated
public enum AccessWhoItemType {
  /**
   * Access is immediately granted.
   */
  WhoGrant,

  /**
   * Access will automatically be granted if an access requests is created for this user or group.
   */
  WhoPromise
}
