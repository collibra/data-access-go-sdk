package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible action source for an audit log item.
 */
@Generated
public enum ActionSource {
  /**
   * Unknown source.
   */
  NoActionSource,

  /**
   * Automatic cleanup triggered by an expiration date.
   */
  TimeboundExpiration,

  /**
   * A manual action by a user.
   */
  ManualAction,

  RoleDelegationUpdate,

  /**
   * Automatic cleanup of old access controls.
   */
  CleanupAccessControls,

  /**
   * Automatic soft-deletion of a volatile grant after its last static WHO-link was removed.
   */
  VolatileGrantAutoDeleted,

  /**
   * Automatic cleanup of orphaned issues triggered by entity deletion.
   */
  IssueCleanup,

  /**
   * Automatic creation, extension or deletion of an agent's delegated role.
   */
  DelegatedRoleLifecycle
}
