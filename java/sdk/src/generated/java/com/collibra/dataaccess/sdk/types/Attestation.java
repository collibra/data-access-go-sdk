package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class Attestation implements AttestationResult, SaveAttestationDraftResult, SubmitAttestationResult {
  private String id;

  private AttestationStatus status;

  private Instant completedAt;

  private String comment;

  private Instant createdAt;

  private Instant modifiedAt;

  /**
   * The access control under review.
   */
  private AccessControl accessControl;

  /**
   * The review cycle this attestation belongs to.
   */
  private ReviewCycle reviewCycle;

  /**
   * The review schedule that triggered the cycle this attestation belongs to.
   */
  private ReviewSchedule reviewSchedule;

  /**
   * The user who completed the attestation.
   */
  private User completedBy;

  /**
   * Users assigned to review this attestation.
   */
  private UserConnectionResult assignees;

  /**
   * Deadline inherited from the review cycle.
   */
  private Instant deadline;

  /**
   * Saved review decisions (detail view).
   */
  private List<AttestationDecision> decisions;

  public Attestation() {
  }

  public Attestation(String id, AttestationStatus status, Instant completedAt, String comment,
      Instant createdAt, Instant modifiedAt, AccessControl accessControl, ReviewCycle reviewCycle,
      ReviewSchedule reviewSchedule, User completedBy, UserConnectionResult assignees,
      Instant deadline, List<AttestationDecision> decisions) {
    this.id = id;
    this.status = status;
    this.completedAt = completedAt;
    this.comment = comment;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.accessControl = accessControl;
    this.reviewCycle = reviewCycle;
    this.reviewSchedule = reviewSchedule;
    this.completedBy = completedBy;
    this.assignees = assignees;
    this.deadline = deadline;
    this.decisions = decisions;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public AttestationStatus getStatus() {
    return status;
  }

  public void setStatus(AttestationStatus status) {
    this.status = status;
  }

  public Instant getCompletedAt() {
    return completedAt;
  }

  public void setCompletedAt(Instant completedAt) {
    this.completedAt = completedAt;
  }

  public String getComment() {
    return comment;
  }

  public void setComment(String comment) {
    this.comment = comment;
  }

  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  /**
   * The access control under review.
   */
  public AccessControl getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControl accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The review cycle this attestation belongs to.
   */
  public ReviewCycle getReviewCycle() {
    return reviewCycle;
  }

  public void setReviewCycle(ReviewCycle reviewCycle) {
    this.reviewCycle = reviewCycle;
  }

  /**
   * The review schedule that triggered the cycle this attestation belongs to.
   */
  public ReviewSchedule getReviewSchedule() {
    return reviewSchedule;
  }

  public void setReviewSchedule(ReviewSchedule reviewSchedule) {
    this.reviewSchedule = reviewSchedule;
  }

  /**
   * The user who completed the attestation.
   */
  public User getCompletedBy() {
    return completedBy;
  }

  public void setCompletedBy(User completedBy) {
    this.completedBy = completedBy;
  }

  /**
   * Users assigned to review this attestation.
   */
  public UserConnectionResult getAssignees() {
    return assignees;
  }

  public void setAssignees(UserConnectionResult assignees) {
    this.assignees = assignees;
  }

  /**
   * Deadline inherited from the review cycle.
   */
  public Instant getDeadline() {
    return deadline;
  }

  public void setDeadline(Instant deadline) {
    this.deadline = deadline;
  }

  /**
   * Saved review decisions (detail view).
   */
  public List<AttestationDecision> getDecisions() {
    return decisions;
  }

  public void setDecisions(List<AttestationDecision> decisions) {
    this.decisions = decisions;
  }

  @Override
  public String toString() {
    return "Attestation{id='" + id + "', status='" + status + "', completedAt='" + completedAt + "', comment='" + comment + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', accessControl='" + accessControl + "', reviewCycle='" + reviewCycle + "', reviewSchedule='" + reviewSchedule + "', completedBy='" + completedBy + "', assignees='" + assignees + "', deadline='" + deadline + "', decisions='" + decisions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    Attestation that = (Attestation) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(status, that.status) &&
        Objects.equals(completedAt, that.completedAt) &&
        Objects.equals(comment, that.comment) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(reviewCycle, that.reviewCycle) &&
        Objects.equals(reviewSchedule, that.reviewSchedule) &&
        Objects.equals(completedBy, that.completedBy) &&
        Objects.equals(assignees, that.assignees) &&
        Objects.equals(deadline, that.deadline) &&
        Objects.equals(decisions, that.decisions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, status, completedAt, comment, createdAt, modifiedAt, accessControl, reviewCycle, reviewSchedule, completedBy, assignees, deadline, decisions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private AttestationStatus status;

    private Instant completedAt;

    private String comment;

    private Instant createdAt;

    private Instant modifiedAt;

    /**
     * The access control under review.
     */
    private AccessControl accessControl;

    /**
     * The review cycle this attestation belongs to.
     */
    private ReviewCycle reviewCycle;

    /**
     * The review schedule that triggered the cycle this attestation belongs to.
     */
    private ReviewSchedule reviewSchedule;

    /**
     * The user who completed the attestation.
     */
    private User completedBy;

    /**
     * Users assigned to review this attestation.
     */
    private UserConnectionResult assignees;

    /**
     * Deadline inherited from the review cycle.
     */
    private Instant deadline;

    /**
     * Saved review decisions (detail view).
     */
    private List<AttestationDecision> decisions;

    public Attestation build() {
      Attestation result = new Attestation();
      result.id = this.id;
      result.status = this.status;
      result.completedAt = this.completedAt;
      result.comment = this.comment;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.accessControl = this.accessControl;
      result.reviewCycle = this.reviewCycle;
      result.reviewSchedule = this.reviewSchedule;
      result.completedBy = this.completedBy;
      result.assignees = this.assignees;
      result.deadline = this.deadline;
      result.decisions = this.decisions;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder status(AttestationStatus status) {
      this.status = status;
      return this;
    }

    public Builder completedAt(Instant completedAt) {
      this.completedAt = completedAt;
      return this;
    }

    public Builder comment(String comment) {
      this.comment = comment;
      return this;
    }

    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    /**
     * The access control under review.
     */
    public Builder accessControl(AccessControl accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The review cycle this attestation belongs to.
     */
    public Builder reviewCycle(ReviewCycle reviewCycle) {
      this.reviewCycle = reviewCycle;
      return this;
    }

    /**
     * The review schedule that triggered the cycle this attestation belongs to.
     */
    public Builder reviewSchedule(ReviewSchedule reviewSchedule) {
      this.reviewSchedule = reviewSchedule;
      return this;
    }

    /**
     * The user who completed the attestation.
     */
    public Builder completedBy(User completedBy) {
      this.completedBy = completedBy;
      return this;
    }

    /**
     * Users assigned to review this attestation.
     */
    public Builder assignees(UserConnectionResult assignees) {
      this.assignees = assignees;
      return this;
    }

    /**
     * Deadline inherited from the review cycle.
     */
    public Builder deadline(Instant deadline) {
      this.deadline = deadline;
      return this;
    }

    /**
     * Saved review decisions (detail view).
     */
    public Builder decisions(List<AttestationDecision> decisions) {
      this.decisions = decisions;
      return this;
    }
  }
}
