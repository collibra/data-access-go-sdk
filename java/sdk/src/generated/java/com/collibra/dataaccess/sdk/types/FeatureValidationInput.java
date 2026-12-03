package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class FeatureValidationInput {
  private FeatureId featureId;

  private String featureExtension;

  private CapabilityStatus status;

  private List<RequirementCheckInput> requirements;

  public FeatureValidationInput() {
  }

  public FeatureValidationInput(FeatureId featureId, String featureExtension,
      CapabilityStatus status, List<RequirementCheckInput> requirements) {
    this.featureId = featureId;
    this.featureExtension = featureExtension;
    this.status = status;
    this.requirements = requirements;
  }

  public FeatureId getFeatureId() {
    return featureId;
  }

  public void setFeatureId(FeatureId featureId) {
    this.featureId = featureId;
  }

  public String getFeatureExtension() {
    return featureExtension;
  }

  public void setFeatureExtension(String featureExtension) {
    this.featureExtension = featureExtension;
  }

  public CapabilityStatus getStatus() {
    return status;
  }

  public void setStatus(CapabilityStatus status) {
    this.status = status;
  }

  public List<RequirementCheckInput> getRequirements() {
    return requirements;
  }

  public void setRequirements(List<RequirementCheckInput> requirements) {
    this.requirements = requirements;
  }

  @Override
  public String toString() {
    return "FeatureValidationInput{featureId='" + featureId + "', featureExtension='" + featureExtension + "', status='" + status + "', requirements='" + requirements + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    FeatureValidationInput that = (FeatureValidationInput) o;
    return Objects.equals(featureId, that.featureId) &&
        Objects.equals(featureExtension, that.featureExtension) &&
        Objects.equals(status, that.status) &&
        Objects.equals(requirements, that.requirements);
  }

  @Override
  public int hashCode() {
    return Objects.hash(featureId, featureExtension, status, requirements);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private FeatureId featureId;

    private String featureExtension;

    private CapabilityStatus status;

    private List<RequirementCheckInput> requirements;

    public FeatureValidationInput build() {
      FeatureValidationInput result = new FeatureValidationInput();
      result.featureId = this.featureId;
      result.featureExtension = this.featureExtension;
      result.status = this.status;
      result.requirements = this.requirements;
      return result;
    }

    public Builder featureId(FeatureId featureId) {
      this.featureId = featureId;
      return this;
    }

    public Builder featureExtension(String featureExtension) {
      this.featureExtension = featureExtension;
      return this;
    }

    public Builder status(CapabilityStatus status) {
      this.status = status;
      return this;
    }

    public Builder requirements(List<RequirementCheckInput> requirements) {
      this.requirements = requirements;
      return this;
    }
  }
}
