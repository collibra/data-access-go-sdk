package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class DataSourceMetaDataInput {
  /**
   * The list of data object types that are available in this data source.
   */
  private List<DataObjectTypeInput> dataObjectTypes;

  /**
   * The list of access control types that are available in this data source.
   */
  private List<AccessControlTypeInput> accessControlTypes;

  /**
   * The access control type used to represent SCIM-provisioned groups if it match with a action of the 'Grant'.
   * Must match the `type` of one of the supplied `accessControlTypes`.
   * If null, the current value is left unchanged. If an empty string, the access control action 'Group' is used.
   */
  private String scimAccessControlType;

  /**
   * SupportedFeatures is a list of features supported by the data source
   * Currently supported features: columnMasking, rowFiltering, columnFiltering, dataSharing
   */
  private List<String> supportedFeatures;

  /**
   * type indicates the type of data source (Snowflake, BigQuery, etc.).
   */
  private String type;

  /**
   * Icon the name or base64 encoded version of the icon to use for this data source.
   */
  private String icon;

  /**
   * UsageMetaInfo describes the usage metadata for this data source.
   */
  private UsageMetaInput usageMetaInfo;

  /**
   * If true, access controls will not be unpacked at export time. Otherwise, access controls will be unpacked into native groups and users.
   */
  private Boolean supportsAccessControlInheritance;

  /**
   * Indicates whether the target system supports group inheritance (a group being a member of another group / nested groups).
   * When false, nested groups are unpacked into their effective member users when exporting a group's membership, since the
   * target cannot express group-in-group relationships. When null, the current value is left unchanged. Defaults to true.
   */
  private Boolean supportsGroupInheritance;

  private MaskingMetadataInput maskingMetadata;

  private FilterMetadataInput filterMetadata;

  private ShareMetadataInput shareMetadata;

  /**
   * The data object type that is a valid attach point for a Collibra catalog system asset (e.g. 'metastore' for Databricks).
   * Must match the `type` of one of the supplied `dataObjectTypes`. If null, the current value is left unchanged. If an empty string, the value is cleared.
   */
  private String catalogSystemDataObjectType;

  public DataSourceMetaDataInput() {
  }

  public DataSourceMetaDataInput(List<DataObjectTypeInput> dataObjectTypes,
      List<AccessControlTypeInput> accessControlTypes, String scimAccessControlType,
      List<String> supportedFeatures, String type, String icon, UsageMetaInput usageMetaInfo,
      Boolean supportsAccessControlInheritance, Boolean supportsGroupInheritance,
      MaskingMetadataInput maskingMetadata, FilterMetadataInput filterMetadata,
      ShareMetadataInput shareMetadata, String catalogSystemDataObjectType) {
    this.dataObjectTypes = dataObjectTypes;
    this.accessControlTypes = accessControlTypes;
    this.scimAccessControlType = scimAccessControlType;
    this.supportedFeatures = supportedFeatures;
    this.type = type;
    this.icon = icon;
    this.usageMetaInfo = usageMetaInfo;
    this.supportsAccessControlInheritance = supportsAccessControlInheritance;
    this.supportsGroupInheritance = supportsGroupInheritance;
    this.maskingMetadata = maskingMetadata;
    this.filterMetadata = filterMetadata;
    this.shareMetadata = shareMetadata;
    this.catalogSystemDataObjectType = catalogSystemDataObjectType;
  }

  /**
   * The list of data object types that are available in this data source.
   */
  public List<DataObjectTypeInput> getDataObjectTypes() {
    return dataObjectTypes;
  }

  public void setDataObjectTypes(List<DataObjectTypeInput> dataObjectTypes) {
    this.dataObjectTypes = dataObjectTypes;
  }

  /**
   * The list of access control types that are available in this data source.
   */
  public List<AccessControlTypeInput> getAccessControlTypes() {
    return accessControlTypes;
  }

  public void setAccessControlTypes(List<AccessControlTypeInput> accessControlTypes) {
    this.accessControlTypes = accessControlTypes;
  }

  /**
   * The access control type used to represent SCIM-provisioned groups if it match with a action of the 'Grant'.
   * Must match the `type` of one of the supplied `accessControlTypes`.
   * If null, the current value is left unchanged. If an empty string, the access control action 'Group' is used.
   */
  public String getScimAccessControlType() {
    return scimAccessControlType;
  }

  public void setScimAccessControlType(String scimAccessControlType) {
    this.scimAccessControlType = scimAccessControlType;
  }

  /**
   * SupportedFeatures is a list of features supported by the data source
   * Currently supported features: columnMasking, rowFiltering, columnFiltering, dataSharing
   */
  public List<String> getSupportedFeatures() {
    return supportedFeatures;
  }

  public void setSupportedFeatures(List<String> supportedFeatures) {
    this.supportedFeatures = supportedFeatures;
  }

  /**
   * type indicates the type of data source (Snowflake, BigQuery, etc.).
   */
  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  /**
   * Icon the name or base64 encoded version of the icon to use for this data source.
   */
  public String getIcon() {
    return icon;
  }

  public void setIcon(String icon) {
    this.icon = icon;
  }

  /**
   * UsageMetaInfo describes the usage metadata for this data source.
   */
  public UsageMetaInput getUsageMetaInfo() {
    return usageMetaInfo;
  }

  public void setUsageMetaInfo(UsageMetaInput usageMetaInfo) {
    this.usageMetaInfo = usageMetaInfo;
  }

  /**
   * If true, access controls will not be unpacked at export time. Otherwise, access controls will be unpacked into native groups and users.
   */
  public Boolean getSupportsAccessControlInheritance() {
    return supportsAccessControlInheritance;
  }

  public void setSupportsAccessControlInheritance(Boolean supportsAccessControlInheritance) {
    this.supportsAccessControlInheritance = supportsAccessControlInheritance;
  }

  /**
   * Indicates whether the target system supports group inheritance (a group being a member of another group / nested groups).
   * When false, nested groups are unpacked into their effective member users when exporting a group's membership, since the
   * target cannot express group-in-group relationships. When null, the current value is left unchanged. Defaults to true.
   */
  public Boolean getSupportsGroupInheritance() {
    return supportsGroupInheritance;
  }

  public void setSupportsGroupInheritance(Boolean supportsGroupInheritance) {
    this.supportsGroupInheritance = supportsGroupInheritance;
  }

  public MaskingMetadataInput getMaskingMetadata() {
    return maskingMetadata;
  }

  public void setMaskingMetadata(MaskingMetadataInput maskingMetadata) {
    this.maskingMetadata = maskingMetadata;
  }

  public FilterMetadataInput getFilterMetadata() {
    return filterMetadata;
  }

  public void setFilterMetadata(FilterMetadataInput filterMetadata) {
    this.filterMetadata = filterMetadata;
  }

  public ShareMetadataInput getShareMetadata() {
    return shareMetadata;
  }

  public void setShareMetadata(ShareMetadataInput shareMetadata) {
    this.shareMetadata = shareMetadata;
  }

  /**
   * The data object type that is a valid attach point for a Collibra catalog system asset (e.g. 'metastore' for Databricks).
   * Must match the `type` of one of the supplied `dataObjectTypes`. If null, the current value is left unchanged. If an empty string, the value is cleared.
   */
  public String getCatalogSystemDataObjectType() {
    return catalogSystemDataObjectType;
  }

  public void setCatalogSystemDataObjectType(String catalogSystemDataObjectType) {
    this.catalogSystemDataObjectType = catalogSystemDataObjectType;
  }

  @Override
  public String toString() {
    return "DataSourceMetaDataInput{dataObjectTypes='" + dataObjectTypes + "', accessControlTypes='" + accessControlTypes + "', scimAccessControlType='" + scimAccessControlType + "', supportedFeatures='" + supportedFeatures + "', type='" + type + "', icon='" + icon + "', usageMetaInfo='" + usageMetaInfo + "', supportsAccessControlInheritance='" + supportsAccessControlInheritance + "', supportsGroupInheritance='" + supportsGroupInheritance + "', maskingMetadata='" + maskingMetadata + "', filterMetadata='" + filterMetadata + "', shareMetadata='" + shareMetadata + "', catalogSystemDataObjectType='" + catalogSystemDataObjectType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceMetaDataInput that = (DataSourceMetaDataInput) o;
    return Objects.equals(dataObjectTypes, that.dataObjectTypes) &&
        Objects.equals(accessControlTypes, that.accessControlTypes) &&
        Objects.equals(scimAccessControlType, that.scimAccessControlType) &&
        Objects.equals(supportedFeatures, that.supportedFeatures) &&
        Objects.equals(type, that.type) &&
        Objects.equals(icon, that.icon) &&
        Objects.equals(usageMetaInfo, that.usageMetaInfo) &&
        Objects.equals(supportsAccessControlInheritance, that.supportsAccessControlInheritance) &&
        Objects.equals(supportsGroupInheritance, that.supportsGroupInheritance) &&
        Objects.equals(maskingMetadata, that.maskingMetadata) &&
        Objects.equals(filterMetadata, that.filterMetadata) &&
        Objects.equals(shareMetadata, that.shareMetadata) &&
        Objects.equals(catalogSystemDataObjectType, that.catalogSystemDataObjectType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObjectTypes, accessControlTypes, scimAccessControlType, supportedFeatures, type, icon, usageMetaInfo, supportsAccessControlInheritance, supportsGroupInheritance, maskingMetadata, filterMetadata, shareMetadata, catalogSystemDataObjectType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The list of data object types that are available in this data source.
     */
    private List<DataObjectTypeInput> dataObjectTypes;

    /**
     * The list of access control types that are available in this data source.
     */
    private List<AccessControlTypeInput> accessControlTypes;

    /**
     * The access control type used to represent SCIM-provisioned groups if it match with a action of the 'Grant'.
     * Must match the `type` of one of the supplied `accessControlTypes`.
     * If null, the current value is left unchanged. If an empty string, the access control action 'Group' is used.
     */
    private String scimAccessControlType;

    /**
     * SupportedFeatures is a list of features supported by the data source
     * Currently supported features: columnMasking, rowFiltering, columnFiltering, dataSharing
     */
    private List<String> supportedFeatures;

    /**
     * type indicates the type of data source (Snowflake, BigQuery, etc.).
     */
    private String type;

    /**
     * Icon the name or base64 encoded version of the icon to use for this data source.
     */
    private String icon;

    /**
     * UsageMetaInfo describes the usage metadata for this data source.
     */
    private UsageMetaInput usageMetaInfo;

    /**
     * If true, access controls will not be unpacked at export time. Otherwise, access controls will be unpacked into native groups and users.
     */
    private Boolean supportsAccessControlInheritance;

    /**
     * Indicates whether the target system supports group inheritance (a group being a member of another group / nested groups).
     * When false, nested groups are unpacked into their effective member users when exporting a group's membership, since the
     * target cannot express group-in-group relationships. When null, the current value is left unchanged. Defaults to true.
     */
    private Boolean supportsGroupInheritance;

    private MaskingMetadataInput maskingMetadata;

    private FilterMetadataInput filterMetadata;

    private ShareMetadataInput shareMetadata;

    /**
     * The data object type that is a valid attach point for a Collibra catalog system asset (e.g. 'metastore' for Databricks).
     * Must match the `type` of one of the supplied `dataObjectTypes`. If null, the current value is left unchanged. If an empty string, the value is cleared.
     */
    private String catalogSystemDataObjectType;

    public DataSourceMetaDataInput build() {
      DataSourceMetaDataInput result = new DataSourceMetaDataInput();
      result.dataObjectTypes = this.dataObjectTypes;
      result.accessControlTypes = this.accessControlTypes;
      result.scimAccessControlType = this.scimAccessControlType;
      result.supportedFeatures = this.supportedFeatures;
      result.type = this.type;
      result.icon = this.icon;
      result.usageMetaInfo = this.usageMetaInfo;
      result.supportsAccessControlInheritance = this.supportsAccessControlInheritance;
      result.supportsGroupInheritance = this.supportsGroupInheritance;
      result.maskingMetadata = this.maskingMetadata;
      result.filterMetadata = this.filterMetadata;
      result.shareMetadata = this.shareMetadata;
      result.catalogSystemDataObjectType = this.catalogSystemDataObjectType;
      return result;
    }

    /**
     * The list of data object types that are available in this data source.
     */
    public Builder dataObjectTypes(List<DataObjectTypeInput> dataObjectTypes) {
      this.dataObjectTypes = dataObjectTypes;
      return this;
    }

    /**
     * The list of access control types that are available in this data source.
     */
    public Builder accessControlTypes(List<AccessControlTypeInput> accessControlTypes) {
      this.accessControlTypes = accessControlTypes;
      return this;
    }

    /**
     * The access control type used to represent SCIM-provisioned groups if it match with a action of the 'Grant'.
     * Must match the `type` of one of the supplied `accessControlTypes`.
     * If null, the current value is left unchanged. If an empty string, the access control action 'Group' is used.
     */
    public Builder scimAccessControlType(String scimAccessControlType) {
      this.scimAccessControlType = scimAccessControlType;
      return this;
    }

    /**
     * SupportedFeatures is a list of features supported by the data source
     * Currently supported features: columnMasking, rowFiltering, columnFiltering, dataSharing
     */
    public Builder supportedFeatures(List<String> supportedFeatures) {
      this.supportedFeatures = supportedFeatures;
      return this;
    }

    /**
     * type indicates the type of data source (Snowflake, BigQuery, etc.).
     */
    public Builder type(String type) {
      this.type = type;
      return this;
    }

    /**
     * Icon the name or base64 encoded version of the icon to use for this data source.
     */
    public Builder icon(String icon) {
      this.icon = icon;
      return this;
    }

    /**
     * UsageMetaInfo describes the usage metadata for this data source.
     */
    public Builder usageMetaInfo(UsageMetaInput usageMetaInfo) {
      this.usageMetaInfo = usageMetaInfo;
      return this;
    }

    /**
     * If true, access controls will not be unpacked at export time. Otherwise, access controls will be unpacked into native groups and users.
     */
    public Builder supportsAccessControlInheritance(Boolean supportsAccessControlInheritance) {
      this.supportsAccessControlInheritance = supportsAccessControlInheritance;
      return this;
    }

    /**
     * Indicates whether the target system supports group inheritance (a group being a member of another group / nested groups).
     * When false, nested groups are unpacked into their effective member users when exporting a group's membership, since the
     * target cannot express group-in-group relationships. When null, the current value is left unchanged. Defaults to true.
     */
    public Builder supportsGroupInheritance(Boolean supportsGroupInheritance) {
      this.supportsGroupInheritance = supportsGroupInheritance;
      return this;
    }

    public Builder maskingMetadata(MaskingMetadataInput maskingMetadata) {
      this.maskingMetadata = maskingMetadata;
      return this;
    }

    public Builder filterMetadata(FilterMetadataInput filterMetadata) {
      this.filterMetadata = filterMetadata;
      return this;
    }

    public Builder shareMetadata(ShareMetadataInput shareMetadata) {
      this.shareMetadata = shareMetadata;
      return this;
    }

    /**
     * The data object type that is a valid attach point for a Collibra catalog system asset (e.g. 'metastore' for Databricks).
     * Must match the `type` of one of the supplied `dataObjectTypes`. If null, the current value is left unchanged. If an empty string, the value is cleared.
     */
    public Builder catalogSystemDataObjectType(String catalogSystemDataObjectType) {
      this.catalogSystemDataObjectType = catalogSystemDataObjectType;
      return this;
    }
  }
}
