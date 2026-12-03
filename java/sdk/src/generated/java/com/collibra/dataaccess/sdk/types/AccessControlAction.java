package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible actions for an access control. This determines what the access control will do.
 */
@Generated
public enum AccessControlAction {
  /**
   * For granting users access to data.
   */
  Grant,

  /**
   * For masking data in columns.
   */
  Mask,

  /**
   * For filtering rows in a table or view.
   */
  Filter,

  Share,

  /**
   * For grouping users or other groups. The access control doesn't have WHAT items in this case.
   */
  Group,

  FilterRule,

  /**
   * For a per-access-request grant variation that accumulates approvals from the parent role, masks, and filter rules.
   */
  GrantVariation,

  /**
   * The access an agent may use on behalf of users. Grants nothing on its own.
   */
  DelegationBoundary,

  /**
   * A per-conversation role holding an agent's access on behalf of one user.
   */
  DelegatedRole
}
