package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to create an asset type link configuration.
 */
@Generated
public class AssetTypeLinkConfigurationInput {
  /**
   * The Collibra Asset Type UUID.
   */
  private String assetTypeId;

  /**
   * The list of Relation Type IDs.
   */
  private List<String> relationTypeIds;

  /**
   * Whether this configuration is enabled.
   */
  private boolean enabled;

  /**
   * The list of Grant Category IDs that are supported for this asset type. Must be empty when action is Group.
   */
  private List<String> grantCategoryIds;

  /**
   * The action of the access controls that assets of this type are linked to: Grant (Roles) or Group.
   */
  private AccessControlAction action = AccessControlAction.Grant;

  /**
   * Whether assets of this type that are not linked to a Role or Group can be requested on their data object. Only allowed for asset types that map to data objects (see dataObjectAssetTypeIds).
   */
  private Boolean allowDataObjectAccessRequests = false;

  public AssetTypeLinkConfigurationInput() {
  }

  public AssetTypeLinkConfigurationInput(String assetTypeId, List<String> relationTypeIds,
      boolean enabled, List<String> grantCategoryIds, AccessControlAction action,
      Boolean allowDataObjectAccessRequests) {
    this.assetTypeId = assetTypeId;
    this.relationTypeIds = relationTypeIds;
    this.enabled = enabled;
    this.grantCategoryIds = grantCategoryIds;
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
   * The list of Relation Type IDs.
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
   * The list of Grant Category IDs that are supported for this asset type. Must be empty when action is Group.
   */
  public List<String> getGrantCategoryIds() {
    return grantCategoryIds;
  }

  public void setGrantCategoryIds(List<String> grantCategoryIds) {
    this.grantCategoryIds = grantCategoryIds;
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
  public Boolean getAllowDataObjectAccessRequests() {
    return allowDataObjectAccessRequests;
  }

  public void setAllowDataObjectAccessRequests(Boolean allowDataObjectAccessRequests) {
    this.allowDataObjectAccessRequests = allowDataObjectAccessRequests;
  }

  @Override
  public String toString() {
    return "AssetTypeLinkConfigurationInput{assetTypeId='" + assetTypeId + "', relationTypeIds='" + relationTypeIds + "', enabled='" + enabled + "', grantCategoryIds='" + grantCategoryIds + "', action='" + action + "', allowDataObjectAccessRequests='" + allowDataObjectAccessRequests + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AssetTypeLinkConfigurationInput that = (AssetTypeLinkConfigurationInput) o;
    return Objects.equals(assetTypeId, that.assetTypeId) &&
        Objects.equals(relationTypeIds, that.relationTypeIds) &&
        enabled == that.enabled &&
        Objects.equals(grantCategoryIds, that.grantCategoryIds) &&
        Objects.equals(action, that.action) &&
        Objects.equals(allowDataObjectAccessRequests, that.allowDataObjectAccessRequests);
  }

  @Override
  public int hashCode() {
    return Objects.hash(assetTypeId, relationTypeIds, enabled, grantCategoryIds, action, allowDataObjectAccessRequests);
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
     * The list of Relation Type IDs.
     */
    private List<String> relationTypeIds;

    /**
     * Whether this configuration is enabled.
     */
    private boolean enabled;

    /**
     * The list of Grant Category IDs that are supported for this asset type. Must be empty when action is Group.
     */
    private List<String> grantCategoryIds;

    /**
     * The action of the access controls that assets of this type are linked to: Grant (Roles) or Group.
     */
    private AccessControlAction action = AccessControlAction.Grant;

    /**
     * Whether assets of this type that are not linked to a Role or Group can be requested on their data object. Only allowed for asset types that map to data objects (see dataObjectAssetTypeIds).
     */
    private Boolean allowDataObjectAccessRequests = false;

    public AssetTypeLinkConfigurationInput build() {
      AssetTypeLinkConfigurationInput result = new AssetTypeLinkConfigurationInput();
      result.assetTypeId = this.assetTypeId;
      result.relationTypeIds = this.relationTypeIds;
      result.enabled = this.enabled;
      result.grantCategoryIds = this.grantCategoryIds;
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
     * The list of Relation Type IDs.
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
     * The list of Grant Category IDs that are supported for this asset type. Must be empty when action is Group.
     */
    public Builder grantCategoryIds(List<String> grantCategoryIds) {
      this.grantCategoryIds = grantCategoryIds;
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
    public Builder allowDataObjectAccessRequests(Boolean allowDataObjectAccessRequests) {
      this.allowDataObjectAccessRequests = allowDataObjectAccessRequests;
      return this;
    }
  }
}
