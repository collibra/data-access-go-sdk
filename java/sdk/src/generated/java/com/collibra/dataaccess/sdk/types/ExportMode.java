package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

@Generated
public enum ExportMode {
  /**
   * The export carries the complete state.
   */
  FULL,

  /**
   * The export carries only what changed since the connector last confirmed.
   */
  DIFF
}
