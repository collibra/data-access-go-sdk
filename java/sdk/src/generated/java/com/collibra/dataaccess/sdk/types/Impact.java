package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

@Generated
public enum Impact {
  /**
   * A missing permission disables the whole syncer.
   */
  HARD_BLOCKER,

  /**
   * A missing permission only turns off the feature.
   */
  DISABLES_FEATURE
}
