package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * The meta data about how column masking works in the data source.
 */
@Generated
public class MaskingMetadata {
  /**
   * The available masking types the data source supports.
   */
  private List<MaskType> maskTypes;

  /**
   * The default mask type.
   */
  private String defaultMaskExternalName;

  /**
   * The data object types on which column masking is applicable.
   */
  private List<String> applicableTypes;

  public MaskingMetadata() {
  }

  public MaskingMetadata(List<MaskType> maskTypes, String defaultMaskExternalName,
      List<String> applicableTypes) {
    this.maskTypes = maskTypes;
    this.defaultMaskExternalName = defaultMaskExternalName;
    this.applicableTypes = applicableTypes;
  }

  /**
   * The available masking types the data source supports.
   */
  public List<MaskType> getMaskTypes() {
    return maskTypes;
  }

  public void setMaskTypes(List<MaskType> maskTypes) {
    this.maskTypes = maskTypes;
  }

  /**
   * The default mask type.
   */
  public String getDefaultMaskExternalName() {
    return defaultMaskExternalName;
  }

  public void setDefaultMaskExternalName(String defaultMaskExternalName) {
    this.defaultMaskExternalName = defaultMaskExternalName;
  }

  /**
   * The data object types on which column masking is applicable.
   */
  public List<String> getApplicableTypes() {
    return applicableTypes;
  }

  public void setApplicableTypes(List<String> applicableTypes) {
    this.applicableTypes = applicableTypes;
  }

  @Override
  public String toString() {
    return "MaskingMetadata{maskTypes='" + maskTypes + "', defaultMaskExternalName='" + defaultMaskExternalName + "', applicableTypes='" + applicableTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    MaskingMetadata that = (MaskingMetadata) o;
    return Objects.equals(maskTypes, that.maskTypes) &&
        Objects.equals(defaultMaskExternalName, that.defaultMaskExternalName) &&
        Objects.equals(applicableTypes, that.applicableTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(maskTypes, defaultMaskExternalName, applicableTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The available masking types the data source supports.
     */
    private List<MaskType> maskTypes;

    /**
     * The default mask type.
     */
    private String defaultMaskExternalName;

    /**
     * The data object types on which column masking is applicable.
     */
    private List<String> applicableTypes;

    public MaskingMetadata build() {
      MaskingMetadata result = new MaskingMetadata();
      result.maskTypes = this.maskTypes;
      result.defaultMaskExternalName = this.defaultMaskExternalName;
      result.applicableTypes = this.applicableTypes;
      return result;
    }

    /**
     * The available masking types the data source supports.
     */
    public Builder maskTypes(List<MaskType> maskTypes) {
      this.maskTypes = maskTypes;
      return this;
    }

    /**
     * The default mask type.
     */
    public Builder defaultMaskExternalName(String defaultMaskExternalName) {
      this.defaultMaskExternalName = defaultMaskExternalName;
      return this;
    }

    /**
     * The data object types on which column masking is applicable.
     */
    public Builder applicableTypes(List<String> applicableTypes) {
      this.applicableTypes = applicableTypes;
      return this;
    }
  }
}
