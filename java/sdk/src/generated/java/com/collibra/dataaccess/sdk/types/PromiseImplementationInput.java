package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class PromiseImplementationInput {
  private String sourceAccessControlId;

  private String targetUserId;

  private String targetAccessControlId;

  public PromiseImplementationInput() {
  }

  public PromiseImplementationInput(String sourceAccessControlId, String targetUserId,
      String targetAccessControlId) {
    this.sourceAccessControlId = sourceAccessControlId;
    this.targetUserId = targetUserId;
    this.targetAccessControlId = targetAccessControlId;
  }

  public String getSourceAccessControlId() {
    return sourceAccessControlId;
  }

  public void setSourceAccessControlId(String sourceAccessControlId) {
    this.sourceAccessControlId = sourceAccessControlId;
  }

  public String getTargetUserId() {
    return targetUserId;
  }

  public void setTargetUserId(String targetUserId) {
    this.targetUserId = targetUserId;
  }

  public String getTargetAccessControlId() {
    return targetAccessControlId;
  }

  public void setTargetAccessControlId(String targetAccessControlId) {
    this.targetAccessControlId = targetAccessControlId;
  }

  @Override
  public String toString() {
    return "PromiseImplementationInput{sourceAccessControlId='" + sourceAccessControlId + "', targetUserId='" + targetUserId + "', targetAccessControlId='" + targetAccessControlId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PromiseImplementationInput that = (PromiseImplementationInput) o;
    return Objects.equals(sourceAccessControlId, that.sourceAccessControlId) &&
        Objects.equals(targetUserId, that.targetUserId) &&
        Objects.equals(targetAccessControlId, that.targetAccessControlId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(sourceAccessControlId, targetUserId, targetAccessControlId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String sourceAccessControlId;

    private String targetUserId;

    private String targetAccessControlId;

    public PromiseImplementationInput build() {
      PromiseImplementationInput result = new PromiseImplementationInput();
      result.sourceAccessControlId = this.sourceAccessControlId;
      result.targetUserId = this.targetUserId;
      result.targetAccessControlId = this.targetAccessControlId;
      return result;
    }

    public Builder sourceAccessControlId(String sourceAccessControlId) {
      this.sourceAccessControlId = sourceAccessControlId;
      return this;
    }

    public Builder targetUserId(String targetUserId) {
      this.targetUserId = targetUserId;
      return this;
    }

    public Builder targetAccessControlId(String targetAccessControlId) {
      this.targetAccessControlId = targetAccessControlId;
      return this;
    }
  }
}
