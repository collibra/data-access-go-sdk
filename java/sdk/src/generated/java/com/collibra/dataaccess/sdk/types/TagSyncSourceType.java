package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The kind of Collibra concept that drives a tag synchronization rule.
 */
@Generated
public enum TagSyncSourceType {
  /**
   * A regular asset type, identified by assetTypeId.
   */
  AssetType,

  /**
   * Data Classification, which attaches to technical assets through Collibra's classification mechanism rather than a relation type.
   */
  DataClassification
}
