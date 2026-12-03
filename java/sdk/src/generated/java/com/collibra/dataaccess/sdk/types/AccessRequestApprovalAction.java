package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * An approval or rejection decision on an access request.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessRequestApprovalAction implements AccessRequestActionResult, com.collibra.dataaccess.sdk.types.AccessRequestAction {
  /**
   * Unique identifier of the action.
   */
  private String id;

  /**
   * The user who performed the action.
   */
  private User performedBy;

  /**
   * When the action was performed. Null if no decision has been submitted yet.
   */
  private Instant performedAt;

  /**
   * The approval decision. Null if no decision has been submitted yet.
   */
  private ApprovalDecision decision;

  /**
   * Free-text reason provided by the approver alongside the decision. Null if not provided.
   */
  private String reason;

  public AccessRequestApprovalAction() {
  }

  public AccessRequestApprovalAction(String id, User performedBy, Instant performedAt,
      ApprovalDecision decision, String reason) {
    this.id = id;
    this.performedBy = performedBy;
    this.performedAt = performedAt;
    this.decision = decision;
    this.reason = reason;
  }

  /**
   * Unique identifier of the action.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The user who performed the action.
   */
  public User getPerformedBy() {
    return performedBy;
  }

  public void setPerformedBy(User performedBy) {
    this.performedBy = performedBy;
  }

  /**
   * When the action was performed. Null if no decision has been submitted yet.
   */
  public Instant getPerformedAt() {
    return performedAt;
  }

  public void setPerformedAt(Instant performedAt) {
    this.performedAt = performedAt;
  }

  /**
   * The approval decision. Null if no decision has been submitted yet.
   */
  public ApprovalDecision getDecision() {
    return decision;
  }

  public void setDecision(ApprovalDecision decision) {
    this.decision = decision;
  }

  /**
   * Free-text reason provided by the approver alongside the decision. Null if not provided.
   */
  public String getReason() {
    return reason;
  }

  public void setReason(String reason) {
    this.reason = reason;
  }

  @Override
  public String toString() {
    return "AccessRequestApprovalAction{id='" + id + "', performedBy='" + performedBy + "', performedAt='" + performedAt + "', decision='" + decision + "', reason='" + reason + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestApprovalAction that = (AccessRequestApprovalAction) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(performedBy, that.performedBy) &&
        Objects.equals(performedAt, that.performedAt) &&
        Objects.equals(decision, that.decision) &&
        Objects.equals(reason, that.reason);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, performedBy, performedAt, decision, reason);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Unique identifier of the action.
     */
    private String id;

    /**
     * The user who performed the action.
     */
    private User performedBy;

    /**
     * When the action was performed. Null if no decision has been submitted yet.
     */
    private Instant performedAt;

    /**
     * The approval decision. Null if no decision has been submitted yet.
     */
    private ApprovalDecision decision;

    /**
     * Free-text reason provided by the approver alongside the decision. Null if not provided.
     */
    private String reason;

    public AccessRequestApprovalAction build() {
      AccessRequestApprovalAction result = new AccessRequestApprovalAction();
      result.id = this.id;
      result.performedBy = this.performedBy;
      result.performedAt = this.performedAt;
      result.decision = this.decision;
      result.reason = this.reason;
      return result;
    }

    /**
     * Unique identifier of the action.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The user who performed the action.
     */
    public Builder performedBy(User performedBy) {
      this.performedBy = performedBy;
      return this;
    }

    /**
     * When the action was performed. Null if no decision has been submitted yet.
     */
    public Builder performedAt(Instant performedAt) {
      this.performedAt = performedAt;
      return this;
    }

    /**
     * The approval decision. Null if no decision has been submitted yet.
     */
    public Builder decision(ApprovalDecision decision) {
      this.decision = decision;
      return this;
    }

    /**
     * Free-text reason provided by the approver alongside the decision. Null if not provided.
     */
    public Builder reason(String reason) {
      this.reason = reason;
      return this;
    }
  }
}
