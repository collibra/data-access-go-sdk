package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Specifies the filter options to filter lists of tag values.
 */
@Generated
public class TagValueFilterInput {
  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * Only return tags with a specify key.
   */
  private String key;

  /**
   * Only return values of tags on entities of one of these target types. When omitted or empty, values of tags on all entities are returned.
   */
  private List<TagTargetType> targetTypes;

  public TagValueFilterInput() {
  }

  public TagValueFilterInput(String search, String key, List<TagTargetType> targetTypes) {
    this.search = search;
    this.key = key;
    this.targetTypes = targetTypes;
  }

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  /**
   * Only return tags with a specify key.
   */
  public String getKey() {
    return key;
  }

  public void setKey(String key) {
    this.key = key;
  }

  /**
   * Only return values of tags on entities of one of these target types. When omitted or empty, values of tags on all entities are returned.
   */
  public List<TagTargetType> getTargetTypes() {
    return targetTypes;
  }

  public void setTargetTypes(List<TagTargetType> targetTypes) {
    this.targetTypes = targetTypes;
  }

  @Override
  public String toString() {
    return "TagValueFilterInput{search='" + search + "', key='" + key + "', targetTypes='" + targetTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagValueFilterInput that = (TagValueFilterInput) o;
    return Objects.equals(search, that.search) &&
        Objects.equals(key, that.key) &&
        Objects.equals(targetTypes, that.targetTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(search, key, targetTypes);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * Only return tags with a specify key.
     */
    private String key;

    /**
     * Only return values of tags on entities of one of these target types. When omitted or empty, values of tags on all entities are returned.
     */
    private List<TagTargetType> targetTypes;

    public TagValueFilterInput build() {
      TagValueFilterInput result = new TagValueFilterInput();
      result.search = this.search;
      result.key = this.key;
      result.targetTypes = this.targetTypes;
      return result;
    }

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }

    /**
     * Only return tags with a specify key.
     */
    public Builder key(String key) {
      this.key = key;
      return this;
    }

    /**
     * Only return values of tags on entities of one of these target types. When omitted or empty, values of tags on all entities are returned.
     */
    public Builder targetTypes(List<TagTargetType> targetTypes) {
      this.targetTypes = targetTypes;
      return this;
    }
  }
}
