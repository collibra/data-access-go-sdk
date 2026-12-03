package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Hits are object touches, not statements: a statement touching three objects is three hits.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class UsageInsightsCoverage implements UsageInsightsCoverageResult {
  /**
   * Hits on objects that exist as a data object. Equals the sum of hits in usageInsightsByDataObject.
   */
  private int supportedHits;

  /**
   * Hits on objects with no matching data object, such as row access policies or users. Not listed in usageInsightsByDataObject.
   */
  private int unsupportedHits;

  /**
   * The split per object type as the source system reports it, most unsupported hits first.
   */
  private List<UsageInsightsCoverageByObjectType> byObjectType;

  public UsageInsightsCoverage() {
  }

  public UsageInsightsCoverage(int supportedHits, int unsupportedHits,
      List<UsageInsightsCoverageByObjectType> byObjectType) {
    this.supportedHits = supportedHits;
    this.unsupportedHits = unsupportedHits;
    this.byObjectType = byObjectType;
  }

  /**
   * Hits on objects that exist as a data object. Equals the sum of hits in usageInsightsByDataObject.
   */
  public int getSupportedHits() {
    return supportedHits;
  }

  public void setSupportedHits(int supportedHits) {
    this.supportedHits = supportedHits;
  }

  /**
   * Hits on objects with no matching data object, such as row access policies or users. Not listed in usageInsightsByDataObject.
   */
  public int getUnsupportedHits() {
    return unsupportedHits;
  }

  public void setUnsupportedHits(int unsupportedHits) {
    this.unsupportedHits = unsupportedHits;
  }

  /**
   * The split per object type as the source system reports it, most unsupported hits first.
   */
  public List<UsageInsightsCoverageByObjectType> getByObjectType() {
    return byObjectType;
  }

  public void setByObjectType(List<UsageInsightsCoverageByObjectType> byObjectType) {
    this.byObjectType = byObjectType;
  }

  @Override
  public String toString() {
    return "UsageInsightsCoverage{supportedHits='" + supportedHits + "', unsupportedHits='" + unsupportedHits + "', byObjectType='" + byObjectType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UsageInsightsCoverage that = (UsageInsightsCoverage) o;
    return supportedHits == that.supportedHits &&
        unsupportedHits == that.unsupportedHits &&
        Objects.equals(byObjectType, that.byObjectType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(supportedHits, unsupportedHits, byObjectType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Hits on objects that exist as a data object. Equals the sum of hits in usageInsightsByDataObject.
     */
    private int supportedHits;

    /**
     * Hits on objects with no matching data object, such as row access policies or users. Not listed in usageInsightsByDataObject.
     */
    private int unsupportedHits;

    /**
     * The split per object type as the source system reports it, most unsupported hits first.
     */
    private List<UsageInsightsCoverageByObjectType> byObjectType;

    public UsageInsightsCoverage build() {
      UsageInsightsCoverage result = new UsageInsightsCoverage();
      result.supportedHits = this.supportedHits;
      result.unsupportedHits = this.unsupportedHits;
      result.byObjectType = this.byObjectType;
      return result;
    }

    /**
     * Hits on objects that exist as a data object. Equals the sum of hits in usageInsightsByDataObject.
     */
    public Builder supportedHits(int supportedHits) {
      this.supportedHits = supportedHits;
      return this;
    }

    /**
     * Hits on objects with no matching data object, such as row access policies or users. Not listed in usageInsightsByDataObject.
     */
    public Builder unsupportedHits(int unsupportedHits) {
      this.unsupportedHits = unsupportedHits;
      return this;
    }

    /**
     * The split per object type as the source system reports it, most unsupported hits first.
     */
    public Builder byObjectType(List<UsageInsightsCoverageByObjectType> byObjectType) {
      this.byObjectType = byObjectType;
      return this;
    }
  }
}
