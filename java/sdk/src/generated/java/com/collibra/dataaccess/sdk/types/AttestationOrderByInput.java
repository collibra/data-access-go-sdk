package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Defines the sorting configuration for attestation lists.
 */
@Generated
public class AttestationOrderByInput {
  private Sort deadline;

  private Sort createdAt;

  private Sort modifiedAt;

  private Sort completedAt;

  public AttestationOrderByInput() {
  }

  public AttestationOrderByInput(Sort deadline, Sort createdAt, Sort modifiedAt, Sort completedAt) {
    this.deadline = deadline;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.completedAt = completedAt;
  }

  public Sort getDeadline() {
    return deadline;
  }

  public void setDeadline(Sort deadline) {
    this.deadline = deadline;
  }

  public Sort getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Sort createdAt) {
    this.createdAt = createdAt;
  }

  public Sort getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Sort modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  public Sort getCompletedAt() {
    return completedAt;
  }

  public void setCompletedAt(Sort completedAt) {
    this.completedAt = completedAt;
  }

  @Override
  public String toString() {
    return "AttestationOrderByInput{deadline='" + deadline + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', completedAt='" + completedAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AttestationOrderByInput that = (AttestationOrderByInput) o;
    return Objects.equals(deadline, that.deadline) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(completedAt, that.completedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(deadline, createdAt, modifiedAt, completedAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort deadline;

    private Sort createdAt;

    private Sort modifiedAt;

    private Sort completedAt;

    public AttestationOrderByInput build() {
      AttestationOrderByInput result = new AttestationOrderByInput();
      result.deadline = this.deadline;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.completedAt = this.completedAt;
      return result;
    }

    public Builder deadline(Sort deadline) {
      this.deadline = deadline;
      return this;
    }

    public Builder createdAt(Sort createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    public Builder modifiedAt(Sort modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    public Builder completedAt(Sort completedAt) {
      this.completedAt = completedAt;
      return this;
    }
  }
}
