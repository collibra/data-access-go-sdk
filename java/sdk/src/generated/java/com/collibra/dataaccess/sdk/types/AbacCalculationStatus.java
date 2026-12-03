package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The aggregated ABAC recalculation status of an access control.
 */
@Generated
public enum AbacCalculationStatus {
  /**
   * The access control is external or has no ABAC rules, so no recalculation applies.
   */
  NotApplicable,

  /**
   * The most recent ABAC recalculation succeeded and no newer recalculation is in flight.
   */
  UpToDate,

  /**
   * An ABAC recalculation has been requested or is in progress and has not yet completed.
   */
  Recalculating,

  /**
   * The most recent completed ABAC recalculation attempt failed and no newer recalculation is in flight.
   */
  Failed
}
