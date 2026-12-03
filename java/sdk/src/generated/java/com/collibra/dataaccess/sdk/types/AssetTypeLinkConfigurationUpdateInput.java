package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to update an asset type link configuration.
 */
@Generated
public class AssetTypeLinkConfigurationUpdateInput {
  /**
   * The list of Relation Type IDs.
   */
  private List<String> relationTypeIds;

  /**
   * Whether this configuration is enabled.
   */
  private Boolean enabled;

  /**
   * The list of Grant Category IDs that are supported for this asset type. Must be empty when action is Group.
   */
  private List<String> grantCategoryIds;

  /**
   * The action of the access controls that assets of this type are linked to: Grant (Roles) or Group.
   */
  private AccessControlAction action;

  /**
   * Whether assets of this type that are not linked to a Role or Group can be requested on their data object. Only allowed for asset types that map to data objects (see dataObjectAssetTypeIds).
   */
  private Boolean allowDataObjectAccessRequests;

  public AssetTypeLinkConfigurationUpdateInput() {
  }

  public AssetTypeLinkConfigurationUpdateInput(List<String> relationTypeIds, Boolean enabled,
      List<String> grantCategoryIds, AccessControlAction action,
      Boolean allowDataObjectAccessRequests) {
    this.relationTypeIds = relationTypeIds;
    this.enabled = enabled;
    this.grantCategoryIds = grantCategoryIds;
    this.action = action;
    this.allowDataObjectAccessRequests = allowDataObjectAccessRequests;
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
  public Boolean getEnabled() {
    return enabled;
  }

  public void setEnabled(Boolean enabled) {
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
    return "AssetTypeLinkConfigurationUpdateInput{relationTypeIds='" + relationTypeIds + "', enabled='" + enabled + "', grantCategoryIds='" + grantCategoryIds + "', action='" + action + "', allowDataObjectAccessRequests='" + allowDataObjectAccessRequests + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AssetTypeLinkConfigurationUpdateInput that = (AssetTypeLinkConfigurationUpdateInput) o;
    return Objects.equals(relationTypeIds, that.relationTypeIds) &&
        Objects.equals(enabled, that.enabled) &&
        Objects.equals(grantCategoryIds, that.grantCategoryIds) &&
        Objects.equals(action, that.action) &&
        Objects.equals(allowDataObjectAccessRequests, that.allowDataObjectAccessRequests);
  }

  @Override
  public int hashCode() {
    return Objects.hash(relationTypeIds, enabled, grantCategoryIds, action, allowDataObjectAccessRequests);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The list of Relation Type IDs.
     */
    private List<String> relationTypeIds;

    /**
     * Whether this configuration is enabled.
     */
    private Boolean enabled;

    /**
     * The list of Grant Category IDs that are supported for this asset type. Must be empty when action is Group.
     */
    private List<String> grantCategoryIds;

    /**
     * The action of the access controls that assets of this type are linked to: Grant (Roles) or Group.
     */
    private AccessControlAction action;

    /**
     * Whether assets of this type that are not linked to a Role or Group can be requested on their data object. Only allowed for asset types that map to data objects (see dataObjectAssetTypeIds).
     */
    private Boolean allowDataObjectAccessRequests;

    public AssetTypeLinkConfigurationUpdateInput build() {
      AssetTypeLinkConfigurationUpdateInput result = new AssetTypeLinkConfigurationUpdateInput();
      result.relationTypeIds = this.relationTypeIds;
      result.enabled = this.enabled;
      result.grantCategoryIds = this.grantCategoryIds;
      result.action = this.action;
      result.allowDataObjectAccessRequests = this.allowDataObjectAccessRequests;
      return result;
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
    public Builder enabled(Boolean enabled) {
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
