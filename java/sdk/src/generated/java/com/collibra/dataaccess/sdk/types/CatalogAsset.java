package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Contains the information to link a data object in Collibra Data Access to the corresponding Technical Asset in Collibra Catalog.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class CatalogAsset implements CatalogAssetResult {
  /**
   * The ID of the asset in Collibra Catalog.
   */
  private UUID assetId;

  /**
   * The ID of the type of the asset in Collibra Catalog.
   */
  private UUID assetTypeId;

  /**
   * The data objects that correspond to this catalog asset.
   */
  private List<DataObject> dataObjects;

  /**
   * The role asset link that connects this catalog asset to an access control (Role or Group), if any.
   */
  private RoleAssetLink roleAssetLink;

  /**
   * The data objects that can be requested directly for this asset, because its asset type allows access requests on data objects and it is not linked to a Role or Group. A column asset resolves to its nearest permissionable ancestor. Null when the asset can't be requested on a data object.
   */
  private List<DataObject> requestableDataObjects;

  /**
   * All catalog assets reachable from this asset via the given DGC relation types, with their data objects, fetched in a single call. The traversal is capped server-side, so the result may be truncated (see limitReached).
   */
  private CatalogAssetRelationsPageResult relations;

  public CatalogAsset() {
  }

  public CatalogAsset(UUID assetId, UUID assetTypeId, List<DataObject> dataObjects,
      RoleAssetLink roleAssetLink, List<DataObject> requestableDataObjects,
      CatalogAssetRelationsPageResult relations) {
    this.assetId = assetId;
    this.assetTypeId = assetTypeId;
    this.dataObjects = dataObjects;
    this.roleAssetLink = roleAssetLink;
    this.requestableDataObjects = requestableDataObjects;
    this.relations = relations;
  }

  /**
   * The ID of the asset in Collibra Catalog.
   */
  public UUID getAssetId() {
    return assetId;
  }

  public void setAssetId(UUID assetId) {
    this.assetId = assetId;
  }

  /**
   * The ID of the type of the asset in Collibra Catalog.
   */
  public UUID getAssetTypeId() {
    return assetTypeId;
  }

  public void setAssetTypeId(UUID assetTypeId) {
    this.assetTypeId = assetTypeId;
  }

  /**
   * The data objects that correspond to this catalog asset.
   */
  public List<DataObject> getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(List<DataObject> dataObjects) {
    this.dataObjects = dataObjects;
  }

  /**
   * The role asset link that connects this catalog asset to an access control (Role or Group), if any.
   */
  public RoleAssetLink getRoleAssetLink() {
    return roleAssetLink;
  }

  public void setRoleAssetLink(RoleAssetLink roleAssetLink) {
    this.roleAssetLink = roleAssetLink;
  }

  /**
   * The data objects that can be requested directly for this asset, because its asset type allows access requests on data objects and it is not linked to a Role or Group. A column asset resolves to its nearest permissionable ancestor. Null when the asset can't be requested on a data object.
   */
  public List<DataObject> getRequestableDataObjects() {
    return requestableDataObjects;
  }

  public void setRequestableDataObjects(List<DataObject> requestableDataObjects) {
    this.requestableDataObjects = requestableDataObjects;
  }

  /**
   * All catalog assets reachable from this asset via the given DGC relation types, with their data objects, fetched in a single call. The traversal is capped server-side, so the result may be truncated (see limitReached).
   */
  public CatalogAssetRelationsPageResult getRelations() {
    return relations;
  }

  public void setRelations(CatalogAssetRelationsPageResult relations) {
    this.relations = relations;
  }

  @Override
  public String toString() {
    return "CatalogAsset{assetId='" + assetId + "', assetTypeId='" + assetTypeId + "', dataObjects='" + dataObjects + "', roleAssetLink='" + roleAssetLink + "', requestableDataObjects='" + requestableDataObjects + "', relations='" + relations + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CatalogAsset that = (CatalogAsset) o;
    return Objects.equals(assetId, that.assetId) &&
        Objects.equals(assetTypeId, that.assetTypeId) &&
        Objects.equals(dataObjects, that.dataObjects) &&
        Objects.equals(roleAssetLink, that.roleAssetLink) &&
        Objects.equals(requestableDataObjects, that.requestableDataObjects) &&
        Objects.equals(relations, that.relations);
  }

  @Override
  public int hashCode() {
    return Objects.hash(assetId, assetTypeId, dataObjects, roleAssetLink, requestableDataObjects, relations);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the asset in Collibra Catalog.
     */
    private UUID assetId;

    /**
     * The ID of the type of the asset in Collibra Catalog.
     */
    private UUID assetTypeId;

    /**
     * The data objects that correspond to this catalog asset.
     */
    private List<DataObject> dataObjects;

    /**
     * The role asset link that connects this catalog asset to an access control (Role or Group), if any.
     */
    private RoleAssetLink roleAssetLink;

    /**
     * The data objects that can be requested directly for this asset, because its asset type allows access requests on data objects and it is not linked to a Role or Group. A column asset resolves to its nearest permissionable ancestor. Null when the asset can't be requested on a data object.
     */
    private List<DataObject> requestableDataObjects;

    /**
     * All catalog assets reachable from this asset via the given DGC relation types, with their data objects, fetched in a single call. The traversal is capped server-side, so the result may be truncated (see limitReached).
     */
    private CatalogAssetRelationsPageResult relations;

    public CatalogAsset build() {
      CatalogAsset result = new CatalogAsset();
      result.assetId = this.assetId;
      result.assetTypeId = this.assetTypeId;
      result.dataObjects = this.dataObjects;
      result.roleAssetLink = this.roleAssetLink;
      result.requestableDataObjects = this.requestableDataObjects;
      result.relations = this.relations;
      return result;
    }

    /**
     * The ID of the asset in Collibra Catalog.
     */
    public Builder assetId(UUID assetId) {
      this.assetId = assetId;
      return this;
    }

    /**
     * The ID of the type of the asset in Collibra Catalog.
     */
    public Builder assetTypeId(UUID assetTypeId) {
      this.assetTypeId = assetTypeId;
      return this;
    }

    /**
     * The data objects that correspond to this catalog asset.
     */
    public Builder dataObjects(List<DataObject> dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }

    /**
     * The role asset link that connects this catalog asset to an access control (Role or Group), if any.
     */
    public Builder roleAssetLink(RoleAssetLink roleAssetLink) {
      this.roleAssetLink = roleAssetLink;
      return this;
    }

    /**
     * The data objects that can be requested directly for this asset, because its asset type allows access requests on data objects and it is not linked to a Role or Group. A column asset resolves to its nearest permissionable ancestor. Null when the asset can't be requested on a data object.
     */
    public Builder requestableDataObjects(List<DataObject> requestableDataObjects) {
      this.requestableDataObjects = requestableDataObjects;
      return this;
    }

    /**
     * All catalog assets reachable from this asset via the given DGC relation types, with their data objects, fetched in a single call. The traversal is capped server-side, so the result may be truncated (see limitReached).
     */
    public Builder relations(CatalogAssetRelationsPageResult relations) {
      this.relations = relations;
      return this;
    }
  }
}
