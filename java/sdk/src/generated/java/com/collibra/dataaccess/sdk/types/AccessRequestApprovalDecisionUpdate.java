package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The comment type representing a per-user approval decision recorded on an access request.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessRequestApprovalDecisionUpdate implements MessageValue {
  /**
   * The user who submitted the decision.
   */
  private User performedBy;

  /**
   * The approval decision.
   */
  private ApprovalDecision decision;

  /**
   * Free-text reason provided by the approver alongside the decision. Null if not provided.
   */
  private String reason;

  public AccessRequestApprovalDecisionUpdate() {
  }

  public AccessRequestApprovalDecisionUpdate(User performedBy, ApprovalDecision decision,
      String reason) {
    this.performedBy = performedBy;
    this.decision = decision;
    this.reason = reason;
  }

  /**
   * The user who submitted the decision.
   */
  public User getPerformedBy() {
    return performedBy;
  }

  public void setPerformedBy(User performedBy) {
    this.performedBy = performedBy;
  }

  /**
   * The approval decision.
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
    return "AccessRequestApprovalDecisionUpdate{performedBy='" + performedBy + "', decision='" + decision + "', reason='" + reason + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestApprovalDecisionUpdate that = (AccessRequestApprovalDecisionUpdate) o;
    return Objects.equals(performedBy, that.performedBy) &&
        Objects.equals(decision, that.decision) &&
        Objects.equals(reason, that.reason);
  }

  @Override
  public int hashCode() {
    return Objects.hash(performedBy, decision, reason);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The user who submitted the decision.
     */
    private User performedBy;

    /**
     * The approval decision.
     */
    private ApprovalDecision decision;

    /**
     * Free-text reason provided by the approver alongside the decision. Null if not provided.
     */
    private String reason;

    public AccessRequestApprovalDecisionUpdate build() {
      AccessRequestApprovalDecisionUpdate result = new AccessRequestApprovalDecisionUpdate();
      result.performedBy = this.performedBy;
      result.decision = this.decision;
      result.reason = this.reason;
      return result;
    }

    /**
     * The user who submitted the decision.
     */
    public Builder performedBy(User performedBy) {
      this.performedBy = performedBy;
      return this;
    }

    /**
     * The approval decision.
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
