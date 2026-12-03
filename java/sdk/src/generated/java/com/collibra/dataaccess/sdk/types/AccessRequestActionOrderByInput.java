package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Defines the sorting configuration for access request action lists.
 */
@Generated
public class AccessRequestActionOrderByInput {
  private Sort performedAt;

  public AccessRequestActionOrderByInput() {
  }

  public AccessRequestActionOrderByInput(Sort performedAt) {
    this.performedAt = performedAt;
  }

  public Sort getPerformedAt() {
    return performedAt;
  }

  public void setPerformedAt(Sort performedAt) {
    this.performedAt = performedAt;
  }

  @Override
  public String toString() {
    return "AccessRequestActionOrderByInput{performedAt='" + performedAt + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestActionOrderByInput that = (AccessRequestActionOrderByInput) o;
    return Objects.equals(performedAt, that.performedAt);
  }

  @Override
  public int hashCode() {
    return Objects.hash(performedAt);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort performedAt;

    public AccessRequestActionOrderByInput build() {
      AccessRequestActionOrderByInput result = new AccessRequestActionOrderByInput();
      result.performedAt = this.performedAt;
      return result;
    }

    public Builder performedAt(Sort performedAt) {
      this.performedAt = performedAt;
      return this;
    }
  }
}
