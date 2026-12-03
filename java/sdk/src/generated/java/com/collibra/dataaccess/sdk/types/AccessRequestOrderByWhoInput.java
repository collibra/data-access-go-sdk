package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Defines the sorting configuration for access request WHO items.
 */
@Generated
public class AccessRequestOrderByWhoInput {
  private Sort name;

  public AccessRequestOrderByWhoInput() {
  }

  public AccessRequestOrderByWhoInput(Sort name) {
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
    return "AccessRequestOrderByWhoInput{name='" + name + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestOrderByWhoInput that = (AccessRequestOrderByWhoInput) o;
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

    public AccessRequestOrderByWhoInput build() {
      AccessRequestOrderByWhoInput result = new AccessRequestOrderByWhoInput();
      result.name = this.name;
      return result;
    }

    public Builder name(Sort name) {
      this.name = name;
      return this;
    }
  }
}
