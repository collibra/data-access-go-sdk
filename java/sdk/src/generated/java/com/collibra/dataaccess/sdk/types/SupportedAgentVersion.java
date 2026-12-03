package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class SupportedAgentVersion {
  private String supportedVersions;

  private DeprecatedAgentVersion deprecatedVersions;

  public SupportedAgentVersion() {
  }

  public SupportedAgentVersion(String supportedVersions,
      DeprecatedAgentVersion deprecatedVersions) {
    this.supportedVersions = supportedVersions;
    this.deprecatedVersions = deprecatedVersions;
  }

  public String getSupportedVersions() {
    return supportedVersions;
  }

  public void setSupportedVersions(String supportedVersions) {
    this.supportedVersions = supportedVersions;
  }

  public DeprecatedAgentVersion getDeprecatedVersions() {
    return deprecatedVersions;
  }

  public void setDeprecatedVersions(DeprecatedAgentVersion deprecatedVersions) {
    this.deprecatedVersions = deprecatedVersions;
  }

  @Override
  public String toString() {
    return "SupportedAgentVersion{supportedVersions='" + supportedVersions + "', deprecatedVersions='" + deprecatedVersions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SupportedAgentVersion that = (SupportedAgentVersion) o;
    return Objects.equals(supportedVersions, that.supportedVersions) &&
        Objects.equals(deprecatedVersions, that.deprecatedVersions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(supportedVersions, deprecatedVersions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String supportedVersions;

    private DeprecatedAgentVersion deprecatedVersions;

    public SupportedAgentVersion build() {
      SupportedAgentVersion result = new SupportedAgentVersion();
      result.supportedVersions = this.supportedVersions;
      result.deprecatedVersions = this.deprecatedVersions;
      return result;
    }

    public Builder supportedVersions(String supportedVersions) {
      this.supportedVersions = supportedVersions;
      return this;
    }

    public Builder deprecatedVersions(DeprecatedAgentVersion deprecatedVersions) {
      this.deprecatedVersions = deprecatedVersions;
      return this;
    }
  }
}
