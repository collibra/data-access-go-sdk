package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The comment type representing an update to an access request.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessRequestStatusUpdate implements MessageValue {
  private AccessRequestOutcome outcome;

  private AccessRequestStatus status;

  public AccessRequestStatusUpdate() {
  }

  public AccessRequestStatusUpdate(AccessRequestOutcome outcome, AccessRequestStatus status) {
    this.outcome = outcome;
    this.status = status;
  }

  public AccessRequestOutcome getOutcome() {
    return outcome;
  }

  public void setOutcome(AccessRequestOutcome outcome) {
    this.outcome = outcome;
  }

  public AccessRequestStatus getStatus() {
    return status;
  }

  public void setStatus(AccessRequestStatus status) {
    this.status = status;
  }

  @Override
  public String toString() {
    return "AccessRequestStatusUpdate{outcome='" + outcome + "', status='" + status + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestStatusUpdate that = (AccessRequestStatusUpdate) o;
    return Objects.equals(outcome, that.outcome) &&
        Objects.equals(status, that.status);
  }

  @Override
  public int hashCode() {
    return Objects.hash(outcome, status);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessRequestOutcome outcome;

    private AccessRequestStatus status;

    public AccessRequestStatusUpdate build() {
      AccessRequestStatusUpdate result = new AccessRequestStatusUpdate();
      result.outcome = this.outcome;
      result.status = this.status;
      return result;
    }

    public Builder outcome(AccessRequestOutcome outcome) {
      this.outcome = outcome;
      return this;
    }

    public Builder status(AccessRequestStatus status) {
      this.status = status;
      return this;
    }
  }
}
