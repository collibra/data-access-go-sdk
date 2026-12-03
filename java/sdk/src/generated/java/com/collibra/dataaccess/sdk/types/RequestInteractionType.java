package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;

/**
 * The possible interaction types for an audit log item.
 */
@Generated
public enum RequestInteractionType {
  /**
   * This change was done in the user interface or APIs.
   */
  WebInteraction,

  /**
   * This change was done by a sync.
   */
  AgentInteraction,

  /**
   * This change was done by a sync.
   */
  CliInteraction,

  /**
   * This change was done by an internal system.
   */
  InternalInteraction
}
