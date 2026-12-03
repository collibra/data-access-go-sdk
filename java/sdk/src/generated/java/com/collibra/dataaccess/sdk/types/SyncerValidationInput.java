package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class SyncerValidationInput {
  private String syncer;

  private CapabilityStatus status;

  private List<FeatureValidationInput> features;

  private List<RequirementCheckInput> requirements;

  public SyncerValidationInput() {
  }

  public SyncerValidationInput(String syncer, CapabilityStatus status,
      List<FeatureValidationInput> features, List<RequirementCheckInput> requirements) {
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

  public List<FeatureValidationInput> getFeatures() {
    return features;
  }

  public void setFeatures(List<FeatureValidationInput> features) {
    this.features = features;
  }

  public List<RequirementCheckInput> getRequirements() {
    return requirements;
  }

  public void setRequirements(List<RequirementCheckInput> requirements) {
    this.requirements = requirements;
  }

  @Override
  public String toString() {
    return "SyncerValidationInput{syncer='" + syncer + "', status='" + status + "', features='" + features + "', requirements='" + requirements + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SyncerValidationInput that = (SyncerValidationInput) o;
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

    private List<FeatureValidationInput> features;

    private List<RequirementCheckInput> requirements;

    public SyncerValidationInput build() {
      SyncerValidationInput result = new SyncerValidationInput();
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

    public Builder features(List<FeatureValidationInput> features) {
      this.features = features;
      return this;
    }

    public Builder requirements(List<RequirementCheckInput> requirements) {
      this.requirements = requirements;
      return this;
    }
  }
}
