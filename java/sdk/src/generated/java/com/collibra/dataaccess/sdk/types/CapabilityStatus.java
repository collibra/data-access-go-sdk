package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

@Generated
public enum CapabilityStatus {
  /**
   * All good.
   */
  ENABLED,

  /**
   * A feature is off but the syncer still runs.
   */
  DEGRADED,

  /**
   * The syncer cannot run.
   */
  DISABLED
}
