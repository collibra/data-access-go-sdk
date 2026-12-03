package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * Identifies the provisioning origin of a WHO relationship. Every WHO link carries a source; `Internal` is the default for user / import / DGC / UI-managed links.
 */
@Generated
public enum AccessWhoSource {
  /**
   * Managed by Raito's own paths: regular imports, DGC sync, UI/API edits, ABAC evaluation.
   */
  Internal,

  /**
   * Provisioned by SCIM matching against the source access control's `scimAssignments`.
   */
  Scim
}
