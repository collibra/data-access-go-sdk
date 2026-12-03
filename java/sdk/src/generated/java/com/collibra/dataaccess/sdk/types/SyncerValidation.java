package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * The capability status of one syncer, its features and its syncer-level requirements.
 */
@Generated
public class SyncerValidation {
  private String syncer;

  private CapabilityStatus status;

  private List<FeatureValidation> features;

  /**
   * Syncer-level requirements not tied to a feature.
   */
  private List<RequirementCheck> requirements;

  public SyncerValidation() {
  }

  public SyncerValidation(String syncer, CapabilityStatus status, List<FeatureValidation> features,
      List<RequirementCheck> requirements) {
    this.syncer = syncer;
    this.status = status;
    this.features = features;
    this.requirements = requirements;
  }

  public String getSyncer() {
    return syncer;
  }

  public void setSyncer(String syncer) {
    this.syncer = syncer;
  }

  public CapabilityStatus getStatus() {
    return status;
  }

  public void setStatus(CapabilityStatus status) {
    this.status = status;
  }

  public List<FeatureValidation> getFeatures() {
    return features;
  }

  public void setFeatures(List<FeatureValidation> features) {
    this.features = features;
  }

  /**
   * Syncer-level requirements not tied to a feature.
   */
  public List<RequirementCheck> getRequirements() {
    return requirements;
  }

  public void setRequirements(List<RequirementCheck> requirements) {
    this.requirements = requirements;
  }

  @Override
  public String toString() {
    return "SyncerValidation{syncer='" + syncer + "', status='" + status + "', features='" + features + "', requirements='" + requirements + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SyncerValidation that = (SyncerValidation) o;
    return Objects.equals(syncer, that.syncer) &&
        Objects.equals(status, that.status) &&
        Objects.equals(features, that.features) &&
        Objects.equals(requirements, that.requirements);
  }

  @Override
  public int hashCode() {
    return Objects.hash(syncer, status, features, requirements);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String syncer;

    private CapabilityStatus status;

    private List<FeatureValidation> features;

    /**
     * Syncer-level requirements not tied to a feature.
     */
    private List<RequirementCheck> requirements;

    public SyncerValidation build() {
      SyncerValidation result = new SyncerValidation();
      result.syncer = this.syncer;
      result.status = this.status;
      result.features = this.features;
      result.requirements = this.requirements;
      return result;
    }

    public Builder syncer(String syncer) {
      this.syncer = syncer;
      return this;
    }

    public Builder status(CapabilityStatus status) {
      this.status = status;
      return this;
    }

    public Builder features(List<FeatureValidation> features) {
      this.features = features;
      return this;
    }

    /**
     * Syncer-level requirements not tied to a feature.
     */
    public Builder requirements(List<RequirementCheck> requirements) {
      this.requirements = requirements;
      return this;
    }
  }
}
