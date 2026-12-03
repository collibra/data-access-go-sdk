package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * Describes how the value of a tag is derived from the source asset.
 */
@Generated
public enum TagValueSource {
  /**
   * Use the source asset's display name.
   */
  AssetName,

  /**
   * Use the value of a specific attribute on the source asset.
   */
  Attribute
}
