package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlFilterGroupOrderByInput {
  private Sort accessControlName;

  public AccessControlFilterGroupOrderByInput() {
  }

  public AccessControlFilterGroupOrderByInput(Sort accessControlName) {
    this.accessControlName = accessControlName;
  }

  public Sort getAccessControlName() {
    return accessControlName;
  }

  public void setAccessControlName(Sort accessControlName) {
    this.accessControlName = accessControlName;
  }

  @Override
  public String toString() {
    return "AccessControlFilterGroupOrderByInput{accessControlName='" + accessControlName + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFilterGroupOrderByInput that = (AccessControlFilterGroupOrderByInput) o;
    return Objects.equals(accessControlName, that.accessControlName);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControlName);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort accessControlName;

    public AccessControlFilterGroupOrderByInput build() {
      AccessControlFilterGroupOrderByInput result = new AccessControlFilterGroupOrderByInput();
      result.accessControlName = this.accessControlName;
      return result;
    }

    public Builder accessControlName(Sort accessControlName) {
      this.accessControlName = accessControlName;
      return this;
    }
  }
}
