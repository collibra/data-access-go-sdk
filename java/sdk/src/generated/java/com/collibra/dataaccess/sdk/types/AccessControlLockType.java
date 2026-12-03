package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The types of lock.
 */
@Generated
public enum AccessControlLockType {
  /**
   * The data can only be updated through the import.
   */
  ImportExport,

  /**
   * The data can still be updated through the API, but not in the UI.
   */
  UserOnly,

  /**
   * The lock was set by SCIM matching. It is cleared automatically once no SCIM WHO link references the access control anymore.
   */
  Scim
}
