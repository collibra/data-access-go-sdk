package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class TagSynchronizationRuleInput {
  private boolean enabled;

  private TagSyncSourceType sourceType;

  private String assetTypeId;

  /**
   * Optional for AssetType rules. When set, the source asset is reached by traversing this relation
   * from the technical asset.
   *
   * Null and empty string mean different things. Null leaves the rule's current relation type
   * untouched (on create, that means no relation). An empty string clears it, making the technical
   * asset itself the source asset - in which case tagValue.source must be Attribute, since AssetName
   * would only restate the technical asset's own name.
   */
  private String relationTypeId;

  /**
   * Required when sourceType is AssetType. Ignored for DataClassification.
   */
  private TagValueMappingInput tagValue;

  /**
   * The key under which tags produced by this rule are stored. Required for every source type.
   */
  private String tagKey;

  /**
   * The catalog type(s) this rule applies to. Required (at least one) when sourceType is AssetType.
   * Ignored for DataClassification.
   */
  private List<CatalogType> catalogTypes;

  public TagSynchronizationRuleInput() {
  }

  public TagSynchronizationRuleInput(boolean enabled, TagSyncSourceType sourceType,
      String assetTypeId, String relationTypeId, TagValueMappingInput tagValue, String tagKey,
      List<CatalogType> catalogTypes) {
    this.enabled = enabled;
    this.sourceType = sourceType;
    this.assetTypeId = assetTypeId;
    this.relationTypeId = relationTypeId;
    this.tagValue = tagValue;
    this.tagKey = tagKey;
    this.catalogTypes = catalogTypes;
  }

  public boolean getEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
  }

  public TagSyncSourceType getSourceType() {
    return sourceType;
  }

  public void setSourceType(TagSyncSourceType sourceType) {
    this.sourceType = sourceType;
  }

  public String getAssetTypeId() {
    return assetTypeId;
  }

  public void setAssetTypeId(String assetTypeId) {
    this.assetTypeId = assetTypeId;
  }

  /**
   * Optional for AssetType rules. When set, the source asset is reached by traversing this relation
   * from the technical asset.
   *
   * Null and empty string mean different things. Null leaves the rule's current relation type
   * untouched (on create, that means no relation). An empty string clears it, making the technical
   * asset itself the source asset - in which case tagValue.source must be Attribute, since AssetName
   * would only restate the technical asset's own name.
   */
  public String getRelationTypeId() {
    return relationTypeId;
  }

  public void setRelationTypeId(String relationTypeId) {
    this.relationTypeId = relationTypeId;
  }

  /**
   * Required when sourceType is AssetType. Ignored for DataClassification.
   */
  public TagValueMappingInput getTagValue() {
    return tagValue;
  }

  public void setTagValue(TagValueMappingInput tagValue) {
    this.tagValue = tagValue;
  }

  /**
   * The key under which tags produced by this rule are stored. Required for every source type.
   */
  public String getTagKey() {
    return tagKey;
  }

  public void setTagKey(String tagKey) {
    this.tagKey = tagKey;
  }

  /**
   * The catalog type(s) this rule applies to. Required (at least one) when sourceType is AssetType.
   * Ignored for DataClassification.
   */
  public List<CatalogType> getCatalogTypes() {
    return catalogTypes;
  }

  public void setCatalogTypes(List<CatalogType> catalogTypes) {
    this.catalogTypes = catalogTypes;
  }

  @Override
  public String toString() {
    return "TagSynchronizationRuleInput{enabled='" + enabled + "', sourceType='" + sourceType + "', assetTypeId='" + assetTypeId + "', relationTypeId='" + relationTypeId + "', tagValue='" + tagValue + "', tagKey='" + tagKey + "', catalogTypes='" + catalogTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagSynchronizationRuleInput that = (TagSynchronizationRuleInput) o;
    return enabled == that.enabled &&
        Objects.equals(sourceType, that.sourceType) &&
        Objects.equals(assetTypeId, that.assetTypeId) &&
        Objects.equals(relationTypeId, that.relationTypeId) &&
        Objects.equals(tagValue, that.tagValue) &&
        Objects.equals(tagKey, that.tagKey) &&
        Objects.equals(catalogTypes, that.catalogTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(enabled, sourceType, assetTypeId, relationTypeId, tagValue, tagKey, catalogTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private boolean enabled;

    private TagSyncSourceType sourceType;

    private String assetTypeId;

    /**
     * Optional for AssetType rules. When set, the source asset is reached by traversing this relation
     * from the technical asset.
     *
     * Null and empty string mean different things. Null leaves the rule's current relation type
     * untouched (on create, that means no relation). An empty string clears it, making the technical
     * asset itself the source asset - in which case tagValue.source must be Attribute, since AssetName
     * would only restate the technical asset's own name.
     */
    private String relationTypeId;

    /**
     * Required when sourceType is AssetType. Ignored for DataClassification.
     */
    private TagValueMappingInput tagValue;

    /**
     * The key under which tags produced by this rule are stored. Required for every source type.
     */
    private String tagKey;

    /**
     * The catalog type(s) this rule applies to. Required (at least one) when sourceType is AssetType.
     * Ignored for DataClassification.
     */
    private List<CatalogType> catalogTypes;

    public TagSynchronizationRuleInput build() {
      TagSynchronizationRuleInput result = new TagSynchronizationRuleInput();
      result.enabled = this.enabled;
      result.sourceType = this.sourceType;
      result.assetTypeId = this.assetTypeId;
      result.relationTypeId = this.relationTypeId;
      result.tagValue = this.tagValue;
      result.tagKey = this.tagKey;
      result.catalogTypes = this.catalogTypes;
      return result;
    }

    public Builder enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    public Builder sourceType(TagSyncSourceType sourceType) {
      this.sourceType = sourceType;
      return this;
    }

    public Builder assetTypeId(String assetTypeId) {
      this.assetTypeId = assetTypeId;
      return this;
    }

    /**
     * Optional for AssetType rules. When set, the source asset is reached by traversing this relation
     * from the technical asset.
     *
     * Null and empty string mean different things. Null leaves the rule's current relation type
     * untouched (on create, that means no relation). An empty string clears it, making the technical
     * asset itself the source asset - in which case tagValue.source must be Attribute, since AssetName
     * would only restate the technical asset's own name.
     */
    public Builder relationTypeId(String relationTypeId) {
      this.relationTypeId = relationTypeId;
      return this;
    }

    /**
     * Required when sourceType is AssetType. Ignored for DataClassification.
     */
    public Builder tagValue(TagValueMappingInput tagValue) {
      this.tagValue = tagValue;
      return this;
    }

    /**
     * The key under which tags produced by this rule are stored. Required for every source type.
     */
    public Builder tagKey(String tagKey) {
      this.tagKey = tagKey;
      return this;
    }

    /**
     * The catalog type(s) this rule applies to. Required (at least one) when sourceType is AssetType.
     * Ignored for DataClassification.
     */
    public Builder catalogTypes(List<CatalogType> catalogTypes) {
      this.catalogTypes = catalogTypes;
      return this;
    }
  }
}
