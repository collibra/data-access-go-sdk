package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * Why a delegated role cannot be exported to a data source it reaches.
 */
@Generated
public enum DataSourceDropReason {
  /**
   * The agent has no account in the data source.
   */
  NoAgentAccount,

  /**
   * The role would join a mask that is not exported.
   */
  ExternalMask,

  /**
   * The role would join a filter rule that is not exported.
   */
  ExternalFilterRule
}
