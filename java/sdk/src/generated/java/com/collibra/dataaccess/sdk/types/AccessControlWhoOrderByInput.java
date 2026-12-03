package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Defines the sorting configuration for the access control WHO list.
 */
@Generated
public class AccessControlWhoOrderByInput {
  private Sort name;

  public AccessControlWhoOrderByInput() {
  }

  public AccessControlWhoOrderByInput(Sort name) {
    this.name = name;
  }

  public Sort getName() {
    return name;
  }

  public void setName(Sort name) {
    this.name = name;
  }

  @Override
  public String toString() {
    return "AccessControlWhoOrderByInput{name='" + name + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhoOrderByInput that = (AccessControlWhoOrderByInput) o;
    return Objects.equals(name, that.name);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort name;

    public AccessControlWhoOrderByInput build() {
      AccessControlWhoOrderByInput result = new AccessControlWhoOrderByInput();
      result.name = this.name;
      return result;
    }

    public Builder name(Sort name) {
      this.name = name;
      return this;
    }
  }
}
