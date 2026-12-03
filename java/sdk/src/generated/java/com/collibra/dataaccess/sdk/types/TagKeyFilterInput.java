package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Specifies the filter options to filter lists of tags.
 */
@Generated
public class TagKeyFilterInput {
  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * Only return keys of tags on entities of one of these target types. When omitted or empty, keys of tags on all entities are returned.
   */
  private List<TagTargetType> targetTypes;

  public TagKeyFilterInput() {
  }

  public TagKeyFilterInput(String search, List<TagTargetType> targetTypes) {
    this.search = search;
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
   * Only return keys of tags on entities of one of these target types. When omitted or empty, keys of tags on all entities are returned.
   */
  public List<TagTargetType> getTargetTypes() {
    return targetTypes;
  }

  public void setTargetTypes(List<TagTargetType> targetTypes) {
    this.targetTypes = targetTypes;
  }

  @Override
  public String toString() {
    return "TagKeyFilterInput{search='" + search + "', targetTypes='" + targetTypes + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    TagKeyFilterInput that = (TagKeyFilterInput) o;
    return Objects.equals(search, that.search) &&
        Objects.equals(targetTypes, that.targetTypes);
  }

  @Override
  public int hashCode() {
    return Objects.hash(search, targetTypes);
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
     * Only return keys of tags on entities of one of these target types. When omitted or empty, keys of tags on all entities are returned.
     */
    private List<TagTargetType> targetTypes;

    public TagKeyFilterInput build() {
      TagKeyFilterInput result = new TagKeyFilterInput();
      result.search = this.search;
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
     * Only return keys of tags on entities of one of these target types. When omitted or empty, keys of tags on all entities are returned.
     */
    public Builder targetTypes(List<TagTargetType> targetTypes) {
      this.targetTypes = targetTypes;
      return this;
    }
  }
}
