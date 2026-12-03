package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible outcomes for an access request
 */
@Generated
public enum AccessRequestOutcome {
  /**
   * Not implemented yet.
   */
  None,

  /**
   * Rejected by one of the assignees.
   */
  Rejected,

  /**
   * Fully implemented when closed.
   */
  Implemented,

  /**
   * Only some elements of the request were implemented when closed.
   */
  PartiallyImplemented,

  /**
   * Nothing has been implemented yet (on open)
   */
  NotImplemented,

  /**
   * Only some elements of the request are currently implemented (on open).
   */
  Incomplete,

  /**
   * Canceled by the requester.
   */
  Cancelled
}
