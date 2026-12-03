package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * A rolled-up requirement. With alternatives it is GRANTED if any alternative is GRANTED; the alternatives carry their individual statuses for display.
 */
@Generated
public class RequirementCheck {
  private PermissionStatus status;

  private Impact impact;

  private String reason;

  private List<PermissionCheck> alternatives;

  public RequirementCheck() {
  }

  public RequirementCheck(PermissionStatus status, Impact impact, String reason,
      List<PermissionCheck> alternatives) {
    this.status = status;
    this.impact = impact;
    this.reason = reason;
    this.alternatives = alternatives;
  }

  public PermissionStatus getStatus() {
    return status;
  }

  public void setStatus(PermissionStatus status) {
    this.status = status;
  }

  public Impact getImpact() {
    return impact;
  }

  public void setImpact(Impact impact) {
    this.impact = impact;
  }

  public String getReason() {
    return reason;
  }

  public void setReason(String reason) {
    this.reason = reason;
  }

  public List<PermissionCheck> getAlternatives() {
    return alternatives;
  }

  public void setAlternatives(List<PermissionCheck> alternatives) {
    this.alternatives = alternatives;
  }

  @Override
  public String toString() {
    return "RequirementCheck{status='" + status + "', impact='" + impact + "', reason='" + reason + "', alternatives='" + alternatives + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    RequirementCheck that = (RequirementCheck) o;
    return Objects.equals(status, that.status) &&
        Objects.equals(impact, that.impact) &&
        Objects.equals(reason, that.reason) &&
        Objects.equals(alternatives, that.alternatives);
  }

  @Override
  public int hashCode() {
    return Objects.hash(status, impact, reason, alternatives);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private PermissionStatus status;

    private Impact impact;

    private String reason;

    private List<PermissionCheck> alternatives;

    public RequirementCheck build() {
      RequirementCheck result = new RequirementCheck();
      result.status = this.status;
      result.impact = this.impact;
      result.reason = this.reason;
      result.alternatives = this.alternatives;
      return result;
    }

    public Builder status(PermissionStatus status) {
      this.status = status;
      return this;
    }

    public Builder impact(Impact impact) {
      this.impact = impact;
      return this;
    }

    public Builder reason(String reason) {
      this.reason = reason;
      return this;
    }

    public Builder alternatives(List<PermissionCheck> alternatives) {
      this.alternatives = alternatives;
      return this;
    }
  }
}
