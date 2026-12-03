package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlMatch {
  private AccessControlResult accessControl;

  private double whoCoverage;

  private double whatCoverage;

  private int sideEffectCount;

  public AccessControlMatch() {
  }

  public AccessControlMatch(AccessControlResult accessControl, double whoCoverage,
      double whatCoverage, int sideEffectCount) {
    this.accessControl = accessControl;
    this.whoCoverage = whoCoverage;
    this.whatCoverage = whatCoverage;
    this.sideEffectCount = sideEffectCount;
  }

  public AccessControlResult getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControlResult accessControl) {
    this.accessControl = accessControl;
  }

  public double getWhoCoverage() {
    return whoCoverage;
  }

  public void setWhoCoverage(double whoCoverage) {
    this.whoCoverage = whoCoverage;
  }

  public double getWhatCoverage() {
    return whatCoverage;
  }

  public void setWhatCoverage(double whatCoverage) {
    this.whatCoverage = whatCoverage;
  }

  public int getSideEffectCount() {
    return sideEffectCount;
  }

  public void setSideEffectCount(int sideEffectCount) {
    this.sideEffectCount = sideEffectCount;
  }

  @Override
  public String toString() {
    return "AccessControlMatch{accessControl='" + accessControl + "', whoCoverage='" + whoCoverage + "', whatCoverage='" + whatCoverage + "', sideEffectCount='" + sideEffectCount + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlMatch that = (AccessControlMatch) o;
    return Objects.equals(accessControl, that.accessControl) &&
        whoCoverage == that.whoCoverage &&
        whatCoverage == that.whatCoverage &&
        sideEffectCount == that.sideEffectCount;
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessControl, whoCoverage, whatCoverage, sideEffectCount);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControlResult accessControl;

    private double whoCoverage;

    private double whatCoverage;

    private int sideEffectCount;

    public AccessControlMatch build() {
      AccessControlMatch result = new AccessControlMatch();
      result.accessControl = this.accessControl;
      result.whoCoverage = this.whoCoverage;
      result.whatCoverage = this.whatCoverage;
      result.sideEffectCount = this.sideEffectCount;
      return result;
    }

    public Builder accessControl(AccessControlResult accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    public Builder whoCoverage(double whoCoverage) {
      this.whoCoverage = whoCoverage;
      return this;
    }

    public Builder whatCoverage(double whatCoverage) {
      this.whatCoverage = whatCoverage;
      return this;
    }

    public Builder sideEffectCount(int sideEffectCount) {
      this.sideEffectCount = sideEffectCount;
      return this;
    }
  }
}
