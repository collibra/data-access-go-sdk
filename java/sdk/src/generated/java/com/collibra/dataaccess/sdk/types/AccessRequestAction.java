package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.String;
import java.time.Instant;

/**
 * An action performed on an access request.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NAME,
    include = JsonTypeInfo.As.PROPERTY,
    property = "__typename"
)
@JsonSubTypes(@JsonSubTypes.Type(value = AccessRequestApprovalAction.class, name = "AccessRequestApprovalAction"))
public interface AccessRequestAction {
  /**
   * Unique identifier of the action.
   */
  String getId();

  /**
   * Unique identifier of the action.
   */
  void setId(String id);

  /**
   * The user who performed the action.
   */
  User getPerformedBy();

  /**
   * The user who performed the action.
   */
  void setPerformedBy(User performedBy);

  /**
   * When the action was performed. Null if no decision has been submitted yet.
   */
  Instant getPerformedAt();

  /**
   * When the action was performed. Null if no decision has been submitted yet.
   */
  void setPerformedAt(Instant performedAt);
}
