package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * Decision for what to do with the GrantVariation artifact when an AR closes as PartiallyImplemented.
 */
@Generated
public enum AccessRequestPartialAction {
  /**
   * Keep the GrantVariation active.
   */
  Keep,

  /**
   * Delete the GrantVariation.
   */
  CleanUp
}
