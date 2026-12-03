package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class PromiseOrderByInput {
  private Sort name;

  private Sort validity;

  public PromiseOrderByInput() {
  }

  public PromiseOrderByInput(Sort name, Sort validity) {
    this.name = name;
    this.validity = validity;
  }

  public Sort getName() {
    return name;
  }

  public void setName(Sort name) {
    this.name = name;
  }

  public Sort getValidity() {
    return validity;
  }

  public void setValidity(Sort validity) {
    this.validity = validity;
  }

  @Override
  public String toString() {
    return "PromiseOrderByInput{name='" + name + "', validity='" + validity + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PromiseOrderByInput that = (PromiseOrderByInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(validity, that.validity);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, validity);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort name;

    private Sort validity;

    public PromiseOrderByInput build() {
      PromiseOrderByInput result = new PromiseOrderByInput();
      result.name = this.name;
      result.validity = this.validity;
      return result;
    }

    public Builder name(Sort name) {
      this.name = name;
      return this;
    }

    public Builder validity(Sort validity) {
      this.validity = validity;
      return this;
    }
  }
}
