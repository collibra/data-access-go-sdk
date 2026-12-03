package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input for submitting an approval decision on an access request.
 */
@Generated
public class SubmitAccessRequestApprovalDecisionInput {
  /**
   * The ID of the access request the decision is being submitted for.
   */
  private String accessRequestId;

  /**
   * The Collibra User UUID of the user performing the decision; translated to a Data Access user ID server-side.
   */
  private String performedBy;

  /**
   * The approval decision.
   */
  private ApprovalDecision decision;

  /**
   * Optional free-text reason provided by the approver alongside the decision.
   */
  private String reason;

  public SubmitAccessRequestApprovalDecisionInput() {
  }

  public SubmitAccessRequestApprovalDecisionInput(String accessRequestId, String performedBy,
      ApprovalDecision decision, String reason) {
    this.accessRequestId = accessRequestId;
    this.performedBy = performedBy;
    this.decision = decision;
    this.reason = reason;
  }

  /**
   * The ID of the access request the decision is being submitted for.
   */
  public String getAccessRequestId() {
    return accessRequestId;
  }

  public void setAccessRequestId(String accessRequestId) {
    this.accessRequestId = accessRequestId;
  }

  /**
   * The Collibra User UUID of the user performing the decision; translated to a Data Access user ID server-side.
   */
  public String getPerformedBy() {
    return performedBy;
  }

  public void setPerformedBy(String performedBy) {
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
   * Optional free-text reason provided by the approver alongside the decision.
   */
  public String getReason() {
    return reason;
  }

  public void setReason(String reason) {
    this.reason = reason;
  }

  @Override
  public String toString() {
    return "SubmitAccessRequestApprovalDecisionInput{accessRequestId='" + accessRequestId + "', performedBy='" + performedBy + "', decision='" + decision + "', reason='" + reason + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SubmitAccessRequestApprovalDecisionInput that = (SubmitAccessRequestApprovalDecisionInput) o;
    return Objects.equals(accessRequestId, that.accessRequestId) &&
        Objects.equals(performedBy, that.performedBy) &&
        Objects.equals(decision, that.decision) &&
        Objects.equals(reason, that.reason);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessRequestId, performedBy, decision, reason);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the access request the decision is being submitted for.
     */
    private String accessRequestId;

    /**
     * The Collibra User UUID of the user performing the decision; translated to a Data Access user ID server-side.
     */
    private String performedBy;

    /**
     * The approval decision.
     */
    private ApprovalDecision decision;

    /**
     * Optional free-text reason provided by the approver alongside the decision.
     */
    private String reason;

    public SubmitAccessRequestApprovalDecisionInput build() {
      SubmitAccessRequestApprovalDecisionInput result = new SubmitAccessRequestApprovalDecisionInput();
      result.accessRequestId = this.accessRequestId;
      result.performedBy = this.performedBy;
      result.decision = this.decision;
      result.reason = this.reason;
      return result;
    }

    /**
     * The ID of the access request the decision is being submitted for.
     */
    public Builder accessRequestId(String accessRequestId) {
      this.accessRequestId = accessRequestId;
      return this;
    }

    /**
     * The Collibra User UUID of the user performing the decision; translated to a Data Access user ID server-side.
     */
    public Builder performedBy(String performedBy) {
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
     * Optional free-text reason provided by the approver alongside the decision.
     */
    public Builder reason(String reason) {
      this.reason = reason;
      return this;
    }
  }
}
