package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class ReviewCycle implements GenerateReviewCycleResult {
  private String id;

  /**
   * The review schedule that triggered this cycle.
   */
  private ReviewSchedule reviewSchedule;

  private Instant startedAt;

  private Instant deadline;

  private ReviewCycleStatus status;

  private Instant createdAt;

  private Instant modifiedAt;

  private AttestationConnectionResult attestations;

  public ReviewCycle() {
  }

  public ReviewCycle(String id, ReviewSchedule reviewSchedule, Instant startedAt, Instant deadline,
      ReviewCycleStatus status, Instant createdAt, Instant modifiedAt,
      AttestationConnectionResult attestations) {
    this.id = id;
    this.reviewSchedule = reviewSchedule;
    this.startedAt = startedAt;
    this.deadline = deadline;
    this.status = status;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.attestations = attestations;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The review schedule that triggered this cycle.
   */
  public ReviewSchedule getReviewSchedule() {
    return reviewSchedule;
  }

  public void setReviewSchedule(ReviewSchedule reviewSchedule) {
    this.reviewSchedule = reviewSchedule;
  }

  public Instant getStartedAt() {
    return startedAt;
  }

  public void setStartedAt(Instant startedAt) {
    this.startedAt = startedAt;
  }

  public Instant getDeadline() {
    return deadline;
  }

  public void setDeadline(Instant deadline) {
    this.deadline = deadline;
  }

  public ReviewCycleStatus getStatus() {
    return status;
  }

  public void setStatus(ReviewCycleStatus status) {
    this.status = status;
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

  public AttestationConnectionResult getAttestations() {
    return attestations;
  }

  public void setAttestations(AttestationConnectionResult attestations) {
    this.attestations = attestations;
  }

  @Override
  public String toString() {
    return "ReviewCycle{id='" + id + "', reviewSchedule='" + reviewSchedule + "', startedAt='" + startedAt + "', deadline='" + deadline + "', status='" + status + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', attestations='" + attestations + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ReviewCycle that = (ReviewCycle) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(reviewSchedule, that.reviewSchedule) &&
        Objects.equals(startedAt, that.startedAt) &&
        Objects.equals(deadline, that.deadline) &&
        Objects.equals(status, that.status) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(attestations, that.attestations);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, reviewSchedule, startedAt, deadline, status, createdAt, modifiedAt, attestations);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    /**
     * The review schedule that triggered this cycle.
     */
    private ReviewSchedule reviewSchedule;

    private Instant startedAt;

    private Instant deadline;

    private ReviewCycleStatus status;

    private Instant createdAt;

    private Instant modifiedAt;

    private AttestationConnectionResult attestations;

    public ReviewCycle build() {
      ReviewCycle result = new ReviewCycle();
      result.id = this.id;
      result.reviewSchedule = this.reviewSchedule;
      result.startedAt = this.startedAt;
      result.deadline = this.deadline;
      result.status = this.status;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.attestations = this.attestations;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The review schedule that triggered this cycle.
     */
    public Builder reviewSchedule(ReviewSchedule reviewSchedule) {
      this.reviewSchedule = reviewSchedule;
      return this;
    }

    public Builder startedAt(Instant startedAt) {
      this.startedAt = startedAt;
      return this;
    }

    public Builder deadline(Instant deadline) {
      this.deadline = deadline;
      return this;
    }

    public Builder status(ReviewCycleStatus status) {
      this.status = status;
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

    public Builder attestations(AttestationConnectionResult attestations) {
      this.attestations = attestations;
      return this;
    }
  }
}
