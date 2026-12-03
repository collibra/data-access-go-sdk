package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlMatchOrderByInput {
  private Sort whoCoverage;

  private Sort whatCoverage;

  private Sort numberOfSideEffects;

  public AccessControlMatchOrderByInput() {
  }

  public AccessControlMatchOrderByInput(Sort whoCoverage, Sort whatCoverage,
      Sort numberOfSideEffects) {
    this.whoCoverage = whoCoverage;
    this.whatCoverage = whatCoverage;
    this.numberOfSideEffects = numberOfSideEffects;
  }

  public Sort getWhoCoverage() {
    return whoCoverage;
  }

  public void setWhoCoverage(Sort whoCoverage) {
    this.whoCoverage = whoCoverage;
  }

  public Sort getWhatCoverage() {
    return whatCoverage;
  }

  public void setWhatCoverage(Sort whatCoverage) {
    this.whatCoverage = whatCoverage;
  }

  public Sort getNumberOfSideEffects() {
    return numberOfSideEffects;
  }

  public void setNumberOfSideEffects(Sort numberOfSideEffects) {
    this.numberOfSideEffects = numberOfSideEffects;
  }

  @Override
  public String toString() {
    return "AccessControlMatchOrderByInput{whoCoverage='" + whoCoverage + "', whatCoverage='" + whatCoverage + "', numberOfSideEffects='" + numberOfSideEffects + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlMatchOrderByInput that = (AccessControlMatchOrderByInput) o;
    return Objects.equals(whoCoverage, that.whoCoverage) &&
        Objects.equals(whatCoverage, that.whatCoverage) &&
        Objects.equals(numberOfSideEffects, that.numberOfSideEffects);
  }

  @Override
  public int hashCode() {
    return Objects.hash(whoCoverage, whatCoverage, numberOfSideEffects);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Sort whoCoverage;

    private Sort whatCoverage;

    private Sort numberOfSideEffects;

    public AccessControlMatchOrderByInput build() {
      AccessControlMatchOrderByInput result = new AccessControlMatchOrderByInput();
      result.whoCoverage = this.whoCoverage;
      result.whatCoverage = this.whatCoverage;
      result.numberOfSideEffects = this.numberOfSideEffects;
      return result;
    }

    public Builder whoCoverage(Sort whoCoverage) {
      this.whoCoverage = whoCoverage;
      return this;
    }

    public Builder whatCoverage(Sort whatCoverage) {
      this.whatCoverage = whatCoverage;
      return this;
    }

    public Builder numberOfSideEffects(Sort numberOfSideEffects) {
      this.numberOfSideEffects = numberOfSideEffects;
      return this;
    }
  }
}
