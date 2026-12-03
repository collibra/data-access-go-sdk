package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

@Generated
public enum SyncStatus {
  /**
   * This data source has not been synced yet.
   */
  NotConnected,

  /**
   * The sync process has failed.
   */
  Failed,

  /**
   * This data source hasn't been synced in a long time.
   */
  OutOfDate,

  /**
   * The sync process is currently running.
   */
  InProgress,

  /**
   * The data source is fully synced.
   */
  Synced,

  /**
   * There are access control changes made in the data source that have not been synced yet.
   */
  OutOfSync
}
