package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class UsageInsightsCoverageByObjectType {
  private String objectType;

  private int supportedHits;

  private int unsupportedHits;

  public UsageInsightsCoverageByObjectType() {
  }

  public UsageInsightsCoverageByObjectType(String objectType, int supportedHits,
      int unsupportedHits) {
    this.objectType = objectType;
    this.supportedHits = supportedHits;
    this.unsupportedHits = unsupportedHits;
  }

  public String getObjectType() {
    return objectType;
  }

  public void setObjectType(String objectType) {
    this.objectType = objectType;
  }

  public int getSupportedHits() {
    return supportedHits;
  }

  public void setSupportedHits(int supportedHits) {
    this.supportedHits = supportedHits;
  }

  public int getUnsupportedHits() {
    return unsupportedHits;
  }

  public void setUnsupportedHits(int unsupportedHits) {
    this.unsupportedHits = unsupportedHits;
  }

  @Override
  public String toString() {
    return "UsageInsightsCoverageByObjectType{objectType='" + objectType + "', supportedHits='" + supportedHits + "', unsupportedHits='" + unsupportedHits + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UsageInsightsCoverageByObjectType that = (UsageInsightsCoverageByObjectType) o;
    return Objects.equals(objectType, that.objectType) &&
        supportedHits == that.supportedHits &&
        unsupportedHits == that.unsupportedHits;
  }

  @Override
  public int hashCode() {
    return Objects.hash(objectType, supportedHits, unsupportedHits);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String objectType;

    private int supportedHits;

    private int unsupportedHits;

    public UsageInsightsCoverageByObjectType build() {
      UsageInsightsCoverageByObjectType result = new UsageInsightsCoverageByObjectType();
      result.objectType = this.objectType;
      result.supportedHits = this.supportedHits;
      result.unsupportedHits = this.unsupportedHits;
      return result;
    }

    public Builder objectType(String objectType) {
      this.objectType = objectType;
      return this;
    }

    public Builder supportedHits(int supportedHits) {
      this.supportedHits = supportedHits;
      return this;
    }

    public Builder unsupportedHits(int unsupportedHits) {
      this.unsupportedHits = unsupportedHits;
      return this;
    }
  }
}
