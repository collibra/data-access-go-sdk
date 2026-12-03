package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents a configuration for linking assets of a specific Collibra Asset Type to their underlying data assets via Relation Type IDs.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AssetTypeLinkConfiguration implements AssetTypeLinkConfigurationResult {
  /**
   * The Collibra Asset Type UUID.
   */
  private String assetTypeId;

  /**
   * The list of Relation Type IDs used to traverse from this asset type to its underlying data assets.
   */
  private List<String> relationTypeIds;

  /**
   * Whether this configuration is enabled.
   */
  private boolean enabled;

  /**
   * The grant categories that are supported for this asset type. Always empty when action is Group.
   */
  private List<GrantCategoryResult> grantCategories;

  /**
   * The action of the access controls that assets of this type are linked to: Grant (Roles) or Group.
   */
  private AccessControlAction action;

  /**
   * Whether assets of this type that are not linked to a Role or Group can be requested on their data object. Only allowed for asset types that map to data objects (see dataObjectAssetTypeIds).
   */
  private boolean allowDataObjectAccessRequests;

  public AssetTypeLinkConfiguration() {
  }

  public AssetTypeLinkConfiguration(String assetTypeId, List<String> relationTypeIds,
      boolean enabled, List<GrantCategoryResult> grantCategories, AccessControlAction action,
      boolean allowDataObjectAccessRequests) {
    this.assetTypeId = assetTypeId;
    this.relationTypeIds = relationTypeIds;
    this.enabled = enabled;
    this.grantCategories = grantCategories;
    this.action = action;
    this.allowDataObjectAccessRequests = allowDataObjectAccessRequests;
  }

  /**
   * The Collibra Asset Type UUID.
   */
  public String getAssetTypeId() {
    return assetTypeId;
  }

  public void setAssetTypeId(String assetTypeId) {
    this.assetTypeId = assetTypeId;
  }

  /**
   * The list of Relation Type IDs used to traverse from this asset type to its underlying data assets.
   */
  public List<String> getRelationTypeIds() {
    return relationTypeIds;
  }

  public void setRelationTypeIds(List<String> relationTypeIds) {
    this.relationTypeIds = relationTypeIds;
  }

  /**
   * Whether this configuration is enabled.
   */
  public boolean getEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  /**
   * The grant categories that are supported for this asset type. Always empty when action is Group.
   */
  public List<GrantCategoryResult> getGrantCategories() {
    return grantCategories;
  }

  public void setGrantCategories(List<GrantCategoryResult> grantCategories) {
    this.grantCategories = grantCategories;
  }

  /**
   * The action of the access controls that assets of this type are linked to: Grant (Roles) or Group.
   */
  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  /**
   * Whether assets of this type that are not linked to a Role or Group can be requested on their data object. Only allowed for asset types that map to data objects (see dataObjectAssetTypeIds).
   */
  public boolean getAllowDataObjectAccessRequests() {
    return allowDataObjectAccessRequests;
  }

  public void setAllowDataObjectAccessRequests(boolean allowDataObjectAccessRequests) {
    this.allowDataObjectAccessRequests = allowDataObjectAccessRequests;
  }

  @Override
  public String toString() {
    return "AssetTypeLinkConfiguration{assetTypeId='" + assetTypeId + "', relationTypeIds='" + relationTypeIds + "', enabled='" + enabled + "', grantCategories='" + grantCategories + "', action='" + action + "', allowDataObjectAccessRequests='" + allowDataObjectAccessRequests + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AssetTypeLinkConfiguration that = (AssetTypeLinkConfiguration) o;
    return Objects.equals(assetTypeId, that.assetTypeId) &&
        Objects.equals(relationTypeIds, that.relationTypeIds) &&
        enabled == that.enabled &&
        Objects.equals(grantCategories, that.grantCategories) &&
        Objects.equals(action, that.action) &&
        allowDataObjectAccessRequests == that.allowDataObjectAccessRequests;
  }

  @Override
  public int hashCode() {
    return Objects.hash(assetTypeId, relationTypeIds, enabled, grantCategories, action, allowDataObjectAccessRequests);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The Collibra Asset Type UUID.
     */
    private String assetTypeId;

    /**
     * The list of Relation Type IDs used to traverse from this asset type to its underlying data assets.
     */
    private List<String> relationTypeIds;

    /**
     * Whether this configuration is enabled.
     */
    private boolean enabled;

    /**
     * The grant categories that are supported for this asset type. Always empty when action is Group.
     */
    private List<GrantCategoryResult> grantCategories;

    /**
     * The action of the access controls that assets of this type are linked to: Grant (Roles) or Group.
     */
    private AccessControlAction action;

    /**
     * Whether assets of this type that are not linked to a Role or Group can be requested on their data object. Only allowed for asset types that map to data objects (see dataObjectAssetTypeIds).
     */
    private boolean allowDataObjectAccessRequests;

    public AssetTypeLinkConfiguration build() {
      AssetTypeLinkConfiguration result = new AssetTypeLinkConfiguration();
      result.assetTypeId = this.assetTypeId;
      result.relationTypeIds = this.relationTypeIds;
      result.enabled = this.enabled;
      result.grantCategories = this.grantCategories;
      result.action = this.action;
      result.allowDataObjectAccessRequests = this.allowDataObjectAccessRequests;
      return result;
    }

    /**
     * The Collibra Asset Type UUID.
     */
    public Builder assetTypeId(String assetTypeId) {
      this.assetTypeId = assetTypeId;
      return this;
    }

    /**
     * The list of Relation Type IDs used to traverse from this asset type to its underlying data assets.
     */
    public Builder relationTypeIds(List<String> relationTypeIds) {
      this.relationTypeIds = relationTypeIds;
      return this;
    }

    /**
     * Whether this configuration is enabled.
     */
    public Builder enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    /**
     * The grant categories that are supported for this asset type. Always empty when action is Group.
     */
    public Builder grantCategories(List<GrantCategoryResult> grantCategories) {
      this.grantCategories = grantCategories;
      return this;
    }

    /**
     * The action of the access controls that assets of this type are linked to: Grant (Roles) or Group.
     */
    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    /**
     * Whether assets of this type that are not linked to a Role or Group can be requested on their data object. Only allowed for asset types that map to data objects (see dataObjectAssetTypeIds).
     */
    public Builder allowDataObjectAccessRequests(boolean allowDataObjectAccessRequests) {
      this.allowDataObjectAccessRequests = allowDataObjectAccessRequests;
      return this;
    }
  }
}
