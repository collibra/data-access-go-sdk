package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * How an owner role assignment was provisioned. Filtering on any of the Derived values is equivalent to filtering on all of them: they only distinguish which system for reporting, not for filtering.
 */
@Generated
public enum OwnerSource {
  /**
   * Assigned through the Data Access management API or UI. Can be unassigned.
   */
  Manual,

  /**
   * Derived from another source system's configuration. Read-only in Data Access.
   */
  DerivedOther,

  /**
   * Derived from Collibra's configuration. Read-only in Data Access.
   */
  DerivedFromCollibra,

  /**
   * Derived from a data source's own metadata (an owners field or a collibra_owner tag in the import). Read-only in Data Access.
   */
  DerivedFromDataSource
}
