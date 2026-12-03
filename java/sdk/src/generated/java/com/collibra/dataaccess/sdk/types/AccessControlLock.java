package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The parts that can possibly be locked on an access control.
 */
@Generated
public enum AccessControlLock {
  /**
   * The users in the WHO list of the access control cannot be edited.
   */
  WhoLock,

  /**
   * The access controls in the WHO list of the access control cannot be edited.
   */
  InheritanceLock,

  /**
   * The WHAT list of the access control cannot be edited.
   */
  WhatLock,

  /**
   * The name of the access control cannot be edited.
   */
  NameLock,

  /**
   * The access control cannot be deleted. This also has the impact that, when the access control is edited, after the synchronization, the access control will be made external again.
   */
  DeleteLock,

  /**
   * The owners of the access control cannot be edited.
   */
  OwnerLock
}
