package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * For filtering the usable data objects of an access control. When using multiple filter options, all these options need to apply to return the item.
 */
@Generated
public class AccessControlUsableAccessFilterInput {
  /**
   * The search string to use on the name and full name of the data object (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * The data object must belong to one of these data sources (by data source ID).
   */
  private List<String> dataSources;

  /**
   * The data object must be granted by at least one access control that has the given tags.
   */
  private List<TagFilter> hasRoleTags;

  public AccessControlUsableAccessFilterInput() {
  }

  public AccessControlUsableAccessFilterInput(String search, List<String> dataSources,
      List<TagFilter> hasRoleTags) {
    this.search = search;
    this.dataSources = dataSources;
    this.hasRoleTags = hasRoleTags;
  }

  /**
   * The search string to use on the name and full name of the data object (will do a case-insensitive 'contains').
   */
  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  /**
   * The data object must belong to one of these data sources (by data source ID).
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * The data object must be granted by at least one access control that has the given tags.
   */
  public List<TagFilter> getHasRoleTags() {
    return hasRoleTags;
  }

  public void setHasRoleTags(List<TagFilter> hasRoleTags) {
    this.hasRoleTags = hasRoleTags;
  }

  @Override
  public String toString() {
    return "AccessControlUsableAccessFilterInput{search='" + search + "', dataSources='" + dataSources + "', hasRoleTags='" + hasRoleTags + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlUsableAccessFilterInput that = (AccessControlUsableAccessFilterInput) o;
    return Objects.equals(search, that.search) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(hasRoleTags, that.hasRoleTags);
  }

  @Override
  public int hashCode() {
    return Objects.hash(search, dataSources, hasRoleTags);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The search string to use on the name and full name of the data object (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * The data object must belong to one of these data sources (by data source ID).
     */
    private List<String> dataSources;

    /**
     * The data object must be granted by at least one access control that has the given tags.
     */
    private List<TagFilter> hasRoleTags;

    public AccessControlUsableAccessFilterInput build() {
      AccessControlUsableAccessFilterInput result = new AccessControlUsableAccessFilterInput();
      result.search = this.search;
      result.dataSources = this.dataSources;
      result.hasRoleTags = this.hasRoleTags;
      return result;
    }

    /**
     * The search string to use on the name and full name of the data object (will do a case-insensitive 'contains').
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }

    /**
     * The data object must belong to one of these data sources (by data source ID).
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * The data object must be granted by at least one access control that has the given tags.
     */
    public Builder hasRoleTags(List<TagFilter> hasRoleTags) {
      this.hasRoleTags = hasRoleTags;
      return this;
    }
  }
}
