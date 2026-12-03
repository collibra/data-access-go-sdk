package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class AttestationFilterInput {
  private List<AttestationStatus> status;

  private List<AccessControlAction> accessControlAction;

  /**
   * Filter by grant category ID (only applies to Grant access controls).
   */
  private String grantCategoryId;

  private String reviewScheduleId;

  /**
   * Filter by access control ID to show attestation history for a specific access control.
   */
  private String accessControlId;

  public AttestationFilterInput() {
  }

  public AttestationFilterInput(List<AttestationStatus> status,
      List<AccessControlAction> accessControlAction, String grantCategoryId,
      String reviewScheduleId, String accessControlId) {
    this.status = status;
    this.accessControlAction = accessControlAction;
    this.grantCategoryId = grantCategoryId;
    this.reviewScheduleId = reviewScheduleId;
    this.accessControlId = accessControlId;
  }

  public List<AttestationStatus> getStatus() {
    return status;
  }

  public void setStatus(List<AttestationStatus> status) {
    this.status = status;
  }

  public List<AccessControlAction> getAccessControlAction() {
    return accessControlAction;
  }

  public void setAccessControlAction(List<AccessControlAction> accessControlAction) {
    this.accessControlAction = accessControlAction;
  }

  /**
   * Filter by grant category ID (only applies to Grant access controls).
   */
  public String getGrantCategoryId() {
    return grantCategoryId;
  }

  public void setGrantCategoryId(String grantCategoryId) {
    this.grantCategoryId = grantCategoryId;
  }

  public String getReviewScheduleId() {
    return reviewScheduleId;
  }

  public void setReviewScheduleId(String reviewScheduleId) {
    this.reviewScheduleId = reviewScheduleId;
  }

  /**
   * Filter by access control ID to show attestation history for a specific access control.
   */
  public String getAccessControlId() {
    return accessControlId;
  }

  public void setAccessControlId(String accessControlId) {
    this.accessControlId = accessControlId;
  }

  @Override
  public String toString() {
    return "AttestationFilterInput{status='" + status + "', accessControlAction='" + accessControlAction + "', grantCategoryId='" + grantCategoryId + "', reviewScheduleId='" + reviewScheduleId + "', accessControlId='" + accessControlId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AttestationFilterInput that = (AttestationFilterInput) o;
    return Objects.equals(status, that.status) &&
        Objects.equals(accessControlAction, that.accessControlAction) &&
        Objects.equals(grantCategoryId, that.grantCategoryId) &&
        Objects.equals(reviewScheduleId, that.reviewScheduleId) &&
        Objects.equals(accessControlId, that.accessControlId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(status, accessControlAction, grantCategoryId, reviewScheduleId, accessControlId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<AttestationStatus> status;

    private List<AccessControlAction> accessControlAction;

    /**
     * Filter by grant category ID (only applies to Grant access controls).
     */
    private String grantCategoryId;

    private String reviewScheduleId;

    /**
     * Filter by access control ID to show attestation history for a specific access control.
     */
    private String accessControlId;

    public AttestationFilterInput build() {
      AttestationFilterInput result = new AttestationFilterInput();
      result.status = this.status;
      result.accessControlAction = this.accessControlAction;
      result.grantCategoryId = this.grantCategoryId;
      result.reviewScheduleId = this.reviewScheduleId;
      result.accessControlId = this.accessControlId;
      return result;
    }

    public Builder status(List<AttestationStatus> status) {
      this.status = status;
      return this;
    }

    public Builder accessControlAction(List<AccessControlAction> accessControlAction) {
      this.accessControlAction = accessControlAction;
      return this;
    }

    /**
     * Filter by grant category ID (only applies to Grant access controls).
     */
    public Builder grantCategoryId(String grantCategoryId) {
      this.grantCategoryId = grantCategoryId;
      return this;
    }

    public Builder reviewScheduleId(String reviewScheduleId) {
      this.reviewScheduleId = reviewScheduleId;
      return this;
    }

    /**
     * Filter by access control ID to show attestation history for a specific access control.
     */
    public Builder accessControlId(String accessControlId) {
      this.accessControlId = accessControlId;
      return this;
    }
  }
}
