package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class MaskingMetadataInput {
  private List<MaskTypeInput> maskTypes;

  private String defaultMaskExternalName;

  private List<String> maskOverridePermissions;

  private List<String> applicableTypes;

  public MaskingMetadataInput() {
  }

  public MaskingMetadataInput(List<MaskTypeInput> maskTypes, String defaultMaskExternalName,
      List<String> maskOverridePermissions, List<String> applicableTypes) {
    this.maskTypes = maskTypes;
    this.defaultMaskExternalName = defaultMaskExternalName;
    this.maskOverridePermissions = maskOverridePermissions;
    this.applicableTypes = applicableTypes;
  }

  public List<MaskTypeInput> getMaskTypes() {
    return maskTypes;
  }

  public void setMaskTypes(List<MaskTypeInput> maskTypes) {
    this.maskTypes = maskTypes;
  }

  public String getDefaultMaskExternalName() {
    return defaultMaskExternalName;
  }

  public void setDefaultMaskExternalName(String defaultMaskExternalName) {
    this.defaultMaskExternalName = defaultMaskExternalName;
  }

  public List<String> getMaskOverridePermissions() {
    return maskOverridePermissions;
  }

  public void setMaskOverridePermissions(List<String> maskOverridePermissions) {
    this.maskOverridePermissions = maskOverridePermissions;
  }

  public List<String> getApplicableTypes() {
    return applicableTypes;
  }

  public void setApplicableTypes(List<String> applicableTypes) {
    this.applicableTypes = applicableTypes;
  }

  @Override
  public String toString() {
    return "MaskingMetadataInput{maskTypes='" + maskTypes + "', defaultMaskExternalName='" + defaultMaskExternalName + "', maskOverridePermissions='" + maskOverridePermissions + "', applicableTypes='" + applicableTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MaskingMetadataInput that = (MaskingMetadataInput) o;
    return Objects.equals(maskTypes, that.maskTypes) &&
        Objects.equals(defaultMaskExternalName, that.defaultMaskExternalName) &&
        Objects.equals(maskOverridePermissions, that.maskOverridePermissions) &&
        Objects.equals(applicableTypes, that.applicableTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(maskTypes, defaultMaskExternalName, maskOverridePermissions, applicableTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<MaskTypeInput> maskTypes;

    private String defaultMaskExternalName;

    private List<String> maskOverridePermissions;

    private List<String> applicableTypes;

    public MaskingMetadataInput build() {
      MaskingMetadataInput result = new MaskingMetadataInput();
      result.maskTypes = this.maskTypes;
      result.defaultMaskExternalName = this.defaultMaskExternalName;
      result.maskOverridePermissions = this.maskOverridePermissions;
      result.applicableTypes = this.applicableTypes;
      return result;
    }

    public Builder maskTypes(List<MaskTypeInput> maskTypes) {
      this.maskTypes = maskTypes;
      return this;
    }

    public Builder defaultMaskExternalName(String defaultMaskExternalName) {
      this.defaultMaskExternalName = defaultMaskExternalName;
      return this;
    }

    public Builder maskOverridePermissions(List<String> maskOverridePermissions) {
      this.maskOverridePermissions = maskOverridePermissions;
      return this;
    }

    public Builder applicableTypes(List<String> applicableTypes) {
      this.applicableTypes = applicableTypes;
      return this;
    }
  }
}
