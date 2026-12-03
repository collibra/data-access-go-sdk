package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Defines the filter options for doing full-text search.
 */
@Generated
public class SearchFilterInput {
  /**
   * Filter only on specific entity types.
   */
  private List<SearchType> types;

  /**
   * To search for data objects and access controls within specific data sources.
   */
  private List<String> dataSources;

  /**
   * To search for data objects with specific data object types.
   */
  private List<String> dataObjectTypes;

  /**
   * To search for data objects within specific data object ancestors.
   */
  private List<String> dataObjectIn;

  /**
   * To search for access controls (grant) with specific categories.
   */
  private List<String> grantCategories;

  /**
   * To search for access controls with specific actions.
   */
  private List<AccessControlAction> accessControlActions;

  /**
   * To search for entities which are owned by the given users or groups.
   */
  private List<String> owners;

  /**
   * To filter the search results by tags. For data objects this will look both up and down in the hierarchy.
   */
  private List<TagFilter> tags;

  public SearchFilterInput() {
  }

  public SearchFilterInput(List<SearchType> types, List<String> dataSources,
      List<String> dataObjectTypes, List<String> dataObjectIn, List<String> grantCategories,
      List<AccessControlAction> accessControlActions, List<String> owners, List<TagFilter> tags) {
    this.types = types;
    this.dataSources = dataSources;
    this.dataObjectTypes = dataObjectTypes;
    this.dataObjectIn = dataObjectIn;
    this.grantCategories = grantCategories;
    this.accessControlActions = accessControlActions;
    this.owners = owners;
    this.tags = tags;
  }

  /**
   * Filter only on specific entity types.
   */
  public List<SearchType> getTypes() {
    return types;
  }

  public void setTypes(List<SearchType> types) {
    this.types = types;
  }

  /**
   * To search for data objects and access controls within specific data sources.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * To search for data objects with specific data object types.
   */
  public List<String> getDataObjectTypes() {
    return dataObjectTypes;
  }

  public void setDataObjectTypes(List<String> dataObjectTypes) {
    this.dataObjectTypes = dataObjectTypes;
  }

  /**
   * To search for data objects within specific data object ancestors.
   */
  public List<String> getDataObjectIn() {
    return dataObjectIn;
  }

  public void setDataObjectIn(List<String> dataObjectIn) {
    this.dataObjectIn = dataObjectIn;
  }

  /**
   * To search for access controls (grant) with specific categories.
   */
  public List<String> getGrantCategories() {
    return grantCategories;
  }

  public void setGrantCategories(List<String> grantCategories) {
    this.grantCategories = grantCategories;
  }

  /**
   * To search for access controls with specific actions.
   */
  public List<AccessControlAction> getAccessControlActions() {
    return accessControlActions;
  }

  public void setAccessControlActions(List<AccessControlAction> accessControlActions) {
    this.accessControlActions = accessControlActions;
  }

  /**
   * To search for entities which are owned by the given users or groups.
   */
  public List<String> getOwners() {
    return owners;
  }

  public void setOwners(List<String> owners) {
    this.owners = owners;
  }

  /**
   * To filter the search results by tags. For data objects this will look both up and down in the hierarchy.
   */
  public List<TagFilter> getTags() {
    return tags;
  }

  public void setTags(List<TagFilter> tags) {
    this.tags = tags;
  }

  @Override
  public String toString() {
    return "SearchFilterInput{types='" + types + "', dataSources='" + dataSources + "', dataObjectTypes='" + dataObjectTypes + "', dataObjectIn='" + dataObjectIn + "', grantCategories='" + grantCategories + "', accessControlActions='" + accessControlActions + "', owners='" + owners + "', tags='" + tags + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    SearchFilterInput that = (SearchFilterInput) o;
    return Objects.equals(types, that.types) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(dataObjectTypes, that.dataObjectTypes) &&
        Objects.equals(dataObjectIn, that.dataObjectIn) &&
        Objects.equals(grantCategories, that.grantCategories) &&
        Objects.equals(accessControlActions, that.accessControlActions) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(tags, that.tags);
  }

  @Override
  public int hashCode() {
    return Objects.hash(types, dataSources, dataObjectTypes, dataObjectIn, grantCategories, accessControlActions, owners, tags);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Filter only on specific entity types.
     */
    private List<SearchType> types;

    /**
     * To search for data objects and access controls within specific data sources.
     */
    private List<String> dataSources;

    /**
     * To search for data objects with specific data object types.
     */
    private List<String> dataObjectTypes;

    /**
     * To search for data objects within specific data object ancestors.
     */
    private List<String> dataObjectIn;

    /**
     * To search for access controls (grant) with specific categories.
     */
    private List<String> grantCategories;

    /**
     * To search for access controls with specific actions.
     */
    private List<AccessControlAction> accessControlActions;

    /**
     * To search for entities which are owned by the given users or groups.
     */
    private List<String> owners;

    /**
     * To filter the search results by tags. For data objects this will look both up and down in the hierarchy.
     */
    private List<TagFilter> tags;

    public SearchFilterInput build() {
      SearchFilterInput result = new SearchFilterInput();
      result.types = this.types;
      result.dataSources = this.dataSources;
      result.dataObjectTypes = this.dataObjectTypes;
      result.dataObjectIn = this.dataObjectIn;
      result.grantCategories = this.grantCategories;
      result.accessControlActions = this.accessControlActions;
      result.owners = this.owners;
      result.tags = this.tags;
      return result;
    }

    /**
     * Filter only on specific entity types.
     */
    public Builder types(List<SearchType> types) {
      this.types = types;
      return this;
    }

    /**
     * To search for data objects and access controls within specific data sources.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * To search for data objects with specific data object types.
     */
    public Builder dataObjectTypes(List<String> dataObjectTypes) {
      this.dataObjectTypes = dataObjectTypes;
      return this;
    }

    /**
     * To search for data objects within specific data object ancestors.
     */
    public Builder dataObjectIn(List<String> dataObjectIn) {
      this.dataObjectIn = dataObjectIn;
      return this;
    }

    /**
     * To search for access controls (grant) with specific categories.
     */
    public Builder grantCategories(List<String> grantCategories) {
      this.grantCategories = grantCategories;
      return this;
    }

    /**
     * To search for access controls with specific actions.
     */
    public Builder accessControlActions(List<AccessControlAction> accessControlActions) {
      this.accessControlActions = accessControlActions;
      return this;
    }

    /**
     * To search for entities which are owned by the given users or groups.
     */
    public Builder owners(List<String> owners) {
      this.owners = owners;
      return this;
    }

    /**
     * To filter the search results by tags. For data objects this will look both up and down in the hierarchy.
     */
    public Builder tags(List<TagFilter> tags) {
      this.tags = tags;
      return this;
    }
  }
}
