package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible decisions for an approval action — used both per-approver and as the step-level outcome.
 */
@Generated
public enum ApprovalDecision {
  /**
   * The request was approved.
   */
  Approved,

  /**
   * The request was rejected.
   */
  Rejected
}
