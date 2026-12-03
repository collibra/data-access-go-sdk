package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The kind of entity a tag is attached to.
 */
@Generated
public enum TagTargetType {
  /**
   * Tags on data objects.
   */
  DataObject,

  /**
   * Tags on data sources.
   */
  DataSource,

  /**
   * Tags on users.
   */
  User,

  /**
   * Tags on accounts.
   */
  Account,

  /**
   * Tags on group access controls.
   */
  Group,

  /**
   * Tags on grant access controls.
   */
  Grant,

  /**
   * Tags on mask access controls.
   */
  Mask,

  /**
   * Tags on filter access controls.
   */
  Filter
}
