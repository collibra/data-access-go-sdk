package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Wraps a Mask or FilterRule AccessControl to be applied as an exception to the parent role in an AR with variations.
 */
@Generated
public class AccessRequestExceptionInput {
  /**
   * The Mask or FilterRule AccessControl to apply as an exception to the parent role.
   */
  private String accessControl;

  public AccessRequestExceptionInput() {
  }

  public AccessRequestExceptionInput(String accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The Mask or FilterRule AccessControl to apply as an exception to the parent role.
   */
  public String getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(String accessControl) {
    this.accessControl = accessControl;
  }

  @Override
  public String toString() {
    return "AccessRequestExceptionInput{accessControl='" + accessControl + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestExceptionInput that = (AccessRequestExceptionInput) o;
    return Objects.equals(accessControl, that.accessControl);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The Mask or FilterRule AccessControl to apply as an exception to the parent role.
     */
    private String accessControl;

    public AccessRequestExceptionInput build() {
      AccessRequestExceptionInput result = new AccessRequestExceptionInput();
      result.accessControl = this.accessControl;
      return result;
    }

    /**
     * The Mask or FilterRule AccessControl to apply as an exception to the parent role.
     */
    public Builder accessControl(String accessControl) {
      this.accessControl = accessControl;
      return this;
    }
  }
}
