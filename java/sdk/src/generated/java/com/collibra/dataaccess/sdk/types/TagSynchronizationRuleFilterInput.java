package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Narrows the list of tag synchronization rules. When several fields are set, a rule must match all of them.
 */
@Generated
public class TagSynchronizationRuleFilterInput {
  /**
   * Only rules whose tag key contains this text, ignoring case.
   */
  private String tagKey;

  /**
   * Only rules scoped to at least one of these catalog types. Data classification rules only apply to
   * columns, so they are included when this contains Column and excluded otherwise.
   */
  private List<CatalogType> catalogTypes;

  public TagSynchronizationRuleFilterInput() {
  }

  public TagSynchronizationRuleFilterInput(String tagKey, List<CatalogType> catalogTypes) {
    this.tagKey = tagKey;
    this.catalogTypes = catalogTypes;
  }

  /**
   * Only rules whose tag key contains this text, ignoring case.
   */
  public String getTagKey() {
    return tagKey;
  }

  public void setTagKey(String tagKey) {
    this.tagKey = tagKey;
  }

  /**
   * Only rules scoped to at least one of these catalog types. Data classification rules only apply to
   * columns, so they are included when this contains Column and excluded otherwise.
   */
  public List<CatalogType> getCatalogTypes() {
    return catalogTypes;
  }

  public void setCatalogTypes(List<CatalogType> catalogTypes) {
    this.catalogTypes = catalogTypes;
  }

  @Override
  public String toString() {
    return "TagSynchronizationRuleFilterInput{tagKey='" + tagKey + "', catalogTypes='" + catalogTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagSynchronizationRuleFilterInput that = (TagSynchronizationRuleFilterInput) o;
    return Objects.equals(tagKey, that.tagKey) &&
        Objects.equals(catalogTypes, that.catalogTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(tagKey, catalogTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Only rules whose tag key contains this text, ignoring case.
     */
    private String tagKey;

    /**
     * Only rules scoped to at least one of these catalog types. Data classification rules only apply to
     * columns, so they are included when this contains Column and excluded otherwise.
     */
    private List<CatalogType> catalogTypes;

    public TagSynchronizationRuleFilterInput build() {
      TagSynchronizationRuleFilterInput result = new TagSynchronizationRuleFilterInput();
      result.tagKey = this.tagKey;
      result.catalogTypes = this.catalogTypes;
      return result;
    }

    /**
     * Only rules whose tag key contains this text, ignoring case.
     */
    public Builder tagKey(String tagKey) {
      this.tagKey = tagKey;
      return this;
    }

    /**
     * Only rules scoped to at least one of these catalog types. Data classification rules only apply to
     * columns, so they are included when this contains Column and excluded otherwise.
     */
    public Builder catalogTypes(List<CatalogType> catalogTypes) {
      this.catalogTypes = catalogTypes;
      return this;
    }
  }
}
