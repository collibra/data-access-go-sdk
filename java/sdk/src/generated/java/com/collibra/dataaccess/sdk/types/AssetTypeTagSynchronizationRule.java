package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * A tag synchronization rule that sources tags from a Collibra asset type.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AssetTypeTagSynchronizationRule implements TagSynchronizationRule, TagSynchronizationRuleResult {
  /**
   * Stable identifier for the rule.
   */
  private String id;

  /**
   * Whether this individual rule is active.
   */
  private boolean enabled;

  /**
   * The Collibra Asset Type UUID.
   */
  private String assetTypeId;

  /**
   * Relation Type UUID used to traverse from the source asset to the technical asset. Null when the rule reads its value from the technical asset itself.
   */
  private String relationTypeId;

  /**
   * The key under which tags produced by this rule are stored.
   */
  private String tagKey;

  /**
   * How the tag value is produced.
   */
  private TagValueMapping tagValue;

  /**
   * The catalog type(s) this rule applies to.
   */
  private List<CatalogType> catalogTypes;

  public AssetTypeTagSynchronizationRule() {
  }

  public AssetTypeTagSynchronizationRule(String id, boolean enabled, String assetTypeId,
      String relationTypeId, String tagKey, TagValueMapping tagValue,
      List<CatalogType> catalogTypes) {
    this.id = id;
    this.enabled = enabled;
    this.assetTypeId = assetTypeId;
    this.relationTypeId = relationTypeId;
    this.tagKey = tagKey;
    this.tagValue = tagValue;
    this.catalogTypes = catalogTypes;
  }

  /**
   * Stable identifier for the rule.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Whether this individual rule is active.
   */
  public boolean getEnabled() {
    return enabled;
  }

  public void setEnabled(boolean enabled) {
    this.enabled = enabled;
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
   * Relation Type UUID used to traverse from the source asset to the technical asset. Null when the rule reads its value from the technical asset itself.
   */
  public String getRelationTypeId() {
    return relationTypeId;
  }

  public void setRelationTypeId(String relationTypeId) {
    this.relationTypeId = relationTypeId;
  }

  /**
   * The key under which tags produced by this rule are stored.
   */
  public String getTagKey() {
    return tagKey;
  }

  public void setTagKey(String tagKey) {
    this.tagKey = tagKey;
  }

  /**
   * How the tag value is produced.
   */
  public TagValueMapping getTagValue() {
    return tagValue;
  }

  public void setTagValue(TagValueMapping tagValue) {
    this.tagValue = tagValue;
  }

  /**
   * The catalog type(s) this rule applies to.
   */
  public List<CatalogType> getCatalogTypes() {
    return catalogTypes;
  }

  public void setCatalogTypes(List<CatalogType> catalogTypes) {
    this.catalogTypes = catalogTypes;
  }

  @Override
  public String toString() {
    return "AssetTypeTagSynchronizationRule{id='" + id + "', enabled='" + enabled + "', assetTypeId='" + assetTypeId + "', relationTypeId='" + relationTypeId + "', tagKey='" + tagKey + "', tagValue='" + tagValue + "', catalogTypes='" + catalogTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AssetTypeTagSynchronizationRule that = (AssetTypeTagSynchronizationRule) o;
    return Objects.equals(id, that.id) &&
        enabled == that.enabled &&
        Objects.equals(assetTypeId, that.assetTypeId) &&
        Objects.equals(relationTypeId, that.relationTypeId) &&
        Objects.equals(tagKey, that.tagKey) &&
        Objects.equals(tagValue, that.tagValue) &&
        Objects.equals(catalogTypes, that.catalogTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, enabled, assetTypeId, relationTypeId, tagKey, tagValue, catalogTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Stable identifier for the rule.
     */
    private String id;

    /**
     * Whether this individual rule is active.
     */
    private boolean enabled;

    /**
     * The Collibra Asset Type UUID.
     */
    private String assetTypeId;

    /**
     * Relation Type UUID used to traverse from the source asset to the technical asset. Null when the rule reads its value from the technical asset itself.
     */
    private String relationTypeId;

    /**
     * The key under which tags produced by this rule are stored.
     */
    private String tagKey;

    /**
     * How the tag value is produced.
     */
    private TagValueMapping tagValue;

    /**
     * The catalog type(s) this rule applies to.
     */
    private List<CatalogType> catalogTypes;

    public AssetTypeTagSynchronizationRule build() {
      AssetTypeTagSynchronizationRule result = new AssetTypeTagSynchronizationRule();
      result.id = this.id;
      result.enabled = this.enabled;
      result.assetTypeId = this.assetTypeId;
      result.relationTypeId = this.relationTypeId;
      result.tagKey = this.tagKey;
      result.tagValue = this.tagValue;
      result.catalogTypes = this.catalogTypes;
      return result;
    }

    /**
     * Stable identifier for the rule.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Whether this individual rule is active.
     */
    public Builder enabled(boolean enabled) {
      this.enabled = enabled;
      return this;
    }

    /**
     * The Collibra Asset Type UUID.
     */
    public Builder assetTypeId(String assetTypeId) {
      this.assetTypeId = assetTypeId;
      return this;
    }

    /**
     * Relation Type UUID used to traverse from the source asset to the technical asset. Null when the rule reads its value from the technical asset itself.
     */
    public Builder relationTypeId(String relationTypeId) {
      this.relationTypeId = relationTypeId;
      return this;
    }

    /**
     * The key under which tags produced by this rule are stored.
     */
    public Builder tagKey(String tagKey) {
      this.tagKey = tagKey;
      return this;
    }

    /**
     * How the tag value is produced.
     */
    public Builder tagValue(TagValueMapping tagValue) {
      this.tagValue = tagValue;
      return this;
    }

    /**
     * The catalog type(s) this rule applies to.
     */
    public Builder catalogTypes(List<CatalogType> catalogTypes) {
      this.catalogTypes = catalogTypes;
      return this;
    }
  }
}
