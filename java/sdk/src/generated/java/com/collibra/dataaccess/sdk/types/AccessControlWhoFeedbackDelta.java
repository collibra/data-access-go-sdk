package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Feedback as deltas, intended for an access control exported diff-based. Confirm the verified outcome for the items of the
 * export you received, not what you changed: an item of `addWho` that is present goes in `confirmedAdded` even if it
 * already was, and an item of `deletedWho` that is absent goes in `confirmedRemoved`. Confirm nothing you could not verify;
 * it is re-sent on the next export. An omitted list is empty, `inheritFrom` entries are read as in `state`, and an item in
 * both lists rejects the feedback.
 */
@Generated
public class AccessControlWhoFeedbackDelta {
  private AccessControlWhoFeedbackState confirmedAdded;

  private AccessControlWhoFeedbackState confirmedRemoved;

  public AccessControlWhoFeedbackDelta() {
  }

  public AccessControlWhoFeedbackDelta(AccessControlWhoFeedbackState confirmedAdded,
      AccessControlWhoFeedbackState confirmedRemoved) {
    this.confirmedAdded = confirmedAdded;
    this.confirmedRemoved = confirmedRemoved;
  }

  public AccessControlWhoFeedbackState getConfirmedAdded() {
    return confirmedAdded;
  }

  public void setConfirmedAdded(AccessControlWhoFeedbackState confirmedAdded) {
    this.confirmedAdded = confirmedAdded;
  }

  public AccessControlWhoFeedbackState getConfirmedRemoved() {
    return confirmedRemoved;
  }

  public void setConfirmedRemoved(AccessControlWhoFeedbackState confirmedRemoved) {
    this.confirmedRemoved = confirmedRemoved;
  }

  @Override
  public String toString() {
    return "AccessControlWhoFeedbackDelta{confirmedAdded='" + confirmedAdded + "', confirmedRemoved='" + confirmedRemoved + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhoFeedbackDelta that = (AccessControlWhoFeedbackDelta) o;
    return Objects.equals(confirmedAdded, that.confirmedAdded) &&
        Objects.equals(confirmedRemoved, that.confirmedRemoved);
  }

  @Override
  public int hashCode() {
    return Objects.hash(confirmedAdded, confirmedRemoved);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControlWhoFeedbackState confirmedAdded;

    private AccessControlWhoFeedbackState confirmedRemoved;

    public AccessControlWhoFeedbackDelta build() {
      AccessControlWhoFeedbackDelta result = new AccessControlWhoFeedbackDelta();
      result.confirmedAdded = this.confirmedAdded;
      result.confirmedRemoved = this.confirmedRemoved;
      return result;
    }

    public Builder confirmedAdded(AccessControlWhoFeedbackState confirmedAdded) {
      this.confirmedAdded = confirmedAdded;
      return this;
    }

    public Builder confirmedRemoved(AccessControlWhoFeedbackState confirmedRemoved) {
      this.confirmedRemoved = confirmedRemoved;
      return this;
    }
  }
}
