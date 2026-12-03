package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object for filtering a list of data objects.
 */
@Generated
public class DataObjectFilterInput {
  /**
   * Limit only to data objects in specific data sources.
   */
  private List<String> dataSources;

  /**
   * Limit only to data objects with given (direct) parents.
   */
  private List<String> parents;

  /**
   * Limit only to data objects with given ancestors.
   */
  private List<String> ancestors;

  /**
   * Limit only to data object with given types. Cannot be used together with the `excludedTypes` filter.
   */
  private List<String> types;

  /**
   * Do not returns data objects with the given types. Cannot be used together with the `types` filter.
   */
  private List<String> excludedTypes;

  /**
   * Only returns data objects of types that can have permissions assigned to them (e.g. this will exclude columns). This is false by default.
   */
  private Boolean canHavePermissions;

  /**
   * Filter on the full names of the data object.
   */
  private List<String> fullNames;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * If true, also data top-level data object of type `datasource` is included.
   */
  private Boolean includeDataSource;

  private Boolean asOwner;

  private Boolean canUse;

  /**
   * Used together with `canUse`: the action of the access control the data objects are selected for.
   */
  private AccessControlAction canUseForAccessControlAction;

  /**
   * Limit the data objects for which any of the given users is an owner.
   */
  private List<String> owners;

  /**
   * If true, also deleted (unknown) data objects are included.
   */
  private Boolean includeDeleted;

  /**
   * Limit to certain data types (typically for columns).
   */
  private List<String> dataTypes;

  /**
   * Excluded a fixed list of data objects.
   */
  private List<String> exclude;

  /**
   * Filters by the tags that the data object has.
   */
  private List<TagFilter> hasTags;

  private List<DataSourceFeatures> supportedDataSourceFeatures;

  private Boolean canRequestAccess;

  /**
   * Return only data objects matched by the given WHAT ABAC rule. The rule's `scope` is mandatory. ANDed with all other filter fields (e.g. `types`, `search`, `dataSources`). `permissions` / `globalPermissions` on the rule are ignored.
   */
  private WhatAbacRuleInput whatAbacRule;

  public DataObjectFilterInput() {
  }

  public DataObjectFilterInput(List<String> dataSources, List<String> parents,
      List<String> ancestors, List<String> types, List<String> excludedTypes,
      Boolean canHavePermissions, List<String> fullNames, String search, Boolean includeDataSource,
      Boolean asOwner, Boolean canUse, AccessControlAction canUseForAccessControlAction,
      List<String> owners, Boolean includeDeleted, List<String> dataTypes, List<String> exclude,
      List<TagFilter> hasTags, List<DataSourceFeatures> supportedDataSourceFeatures,
      Boolean canRequestAccess, WhatAbacRuleInput whatAbacRule) {
    this.dataSources = dataSources;
    this.parents = parents;
    this.ancestors = ancestors;
    this.types = types;
    this.excludedTypes = excludedTypes;
    this.canHavePermissions = canHavePermissions;
    this.fullNames = fullNames;
    this.search = search;
    this.includeDataSource = includeDataSource;
    this.asOwner = asOwner;
    this.canUse = canUse;
    this.canUseForAccessControlAction = canUseForAccessControlAction;
    this.owners = owners;
    this.includeDeleted = includeDeleted;
    this.dataTypes = dataTypes;
    this.exclude = exclude;
    this.hasTags = hasTags;
    this.supportedDataSourceFeatures = supportedDataSourceFeatures;
    this.canRequestAccess = canRequestAccess;
    this.whatAbacRule = whatAbacRule;
  }

  /**
   * Limit only to data objects in specific data sources.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * Limit only to data objects with given (direct) parents.
   */
  public List<String> getParents() {
    return parents;
  }

  public void setParents(List<String> parents) {
    this.parents = parents;
  }

  /**
   * Limit only to data objects with given ancestors.
   */
  public List<String> getAncestors() {
    return ancestors;
  }

  public void setAncestors(List<String> ancestors) {
    this.ancestors = ancestors;
  }

  /**
   * Limit only to data object with given types. Cannot be used together with the `excludedTypes` filter.
   */
  public List<String> getTypes() {
    return types;
  }

  public void setTypes(List<String> types) {
    this.types = types;
  }

  /**
   * Do not returns data objects with the given types. Cannot be used together with the `types` filter.
   */
  public List<String> getExcludedTypes() {
    return excludedTypes;
  }

  public void setExcludedTypes(List<String> excludedTypes) {
    this.excludedTypes = excludedTypes;
  }

  /**
   * Only returns data objects of types that can have permissions assigned to them (e.g. this will exclude columns). This is false by default.
   */
  public Boolean getCanHavePermissions() {
    return canHavePermissions;
  }

  public void setCanHavePermissions(Boolean canHavePermissions) {
    this.canHavePermissions = canHavePermissions;
  }

  /**
   * Filter on the full names of the data object.
   */
  public List<String> getFullNames() {
    return fullNames;
  }

  public void setFullNames(List<String> fullNames) {
    this.fullNames = fullNames;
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
   * If true, also data top-level data object of type `datasource` is included.
   */
  public Boolean getIncludeDataSource() {
    return includeDataSource;
  }

  public void setIncludeDataSource(Boolean includeDataSource) {
    this.includeDataSource = includeDataSource;
  }

  public Boolean getAsOwner() {
    return asOwner;
  }

  public void setAsOwner(Boolean asOwner) {
    this.asOwner = asOwner;
  }

  public Boolean getCanUse() {
    return canUse;
  }

  public void setCanUse(Boolean canUse) {
    this.canUse = canUse;
  }

  /**
   * Used together with `canUse`: the action of the access control the data objects are selected for.
   */
  public AccessControlAction getCanUseForAccessControlAction() {
    return canUseForAccessControlAction;
  }

  public void setCanUseForAccessControlAction(AccessControlAction canUseForAccessControlAction) {
    this.canUseForAccessControlAction = canUseForAccessControlAction;
  }

  /**
   * Limit the data objects for which any of the given users is an owner.
   */
  public List<String> getOwners() {
    return owners;
  }

  public void setOwners(List<String> owners) {
    this.owners = owners;
  }

  /**
   * If true, also deleted (unknown) data objects are included.
   */
  public Boolean getIncludeDeleted() {
    return includeDeleted;
  }

  public void setIncludeDeleted(Boolean includeDeleted) {
    this.includeDeleted = includeDeleted;
  }

  /**
   * Limit to certain data types (typically for columns).
   */
  public List<String> getDataTypes() {
    return dataTypes;
  }

  public void setDataTypes(List<String> dataTypes) {
    this.dataTypes = dataTypes;
  }

  /**
   * Excluded a fixed list of data objects.
   */
  public List<String> getExclude() {
    return exclude;
  }

  public void setExclude(List<String> exclude) {
    this.exclude = exclude;
  }

  /**
   * Filters by the tags that the data object has.
   */
  public List<TagFilter> getHasTags() {
    return hasTags;
  }

  public void setHasTags(List<TagFilter> hasTags) {
    this.hasTags = hasTags;
  }

  public List<DataSourceFeatures> getSupportedDataSourceFeatures() {
    return supportedDataSourceFeatures;
  }

  public void setSupportedDataSourceFeatures(List<DataSourceFeatures> supportedDataSourceFeatures) {
    this.supportedDataSourceFeatures = supportedDataSourceFeatures;
  }

  public Boolean getCanRequestAccess() {
    return canRequestAccess;
  }

  public void setCanRequestAccess(Boolean canRequestAccess) {
    this.canRequestAccess = canRequestAccess;
  }

  /**
   * Return only data objects matched by the given WHAT ABAC rule. The rule's `scope` is mandatory. ANDed with all other filter fields (e.g. `types`, `search`, `dataSources`). `permissions` / `globalPermissions` on the rule are ignored.
   */
  public WhatAbacRuleInput getWhatAbacRule() {
    return whatAbacRule;
  }

  public void setWhatAbacRule(WhatAbacRuleInput whatAbacRule) {
    this.whatAbacRule = whatAbacRule;
  }

  @Override
  public String toString() {
    return "DataObjectFilterInput{dataSources='" + dataSources + "', parents='" + parents + "', ancestors='" + ancestors + "', types='" + types + "', excludedTypes='" + excludedTypes + "', canHavePermissions='" + canHavePermissions + "', fullNames='" + fullNames + "', search='" + search + "', includeDataSource='" + includeDataSource + "', asOwner='" + asOwner + "', canUse='" + canUse + "', canUseForAccessControlAction='" + canUseForAccessControlAction + "', owners='" + owners + "', includeDeleted='" + includeDeleted + "', dataTypes='" + dataTypes + "', exclude='" + exclude + "', hasTags='" + hasTags + "', supportedDataSourceFeatures='" + supportedDataSourceFeatures + "', canRequestAccess='" + canRequestAccess + "', whatAbacRule='" + whatAbacRule + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectFilterInput that = (DataObjectFilterInput) o;
    return Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(parents, that.parents) &&
        Objects.equals(ancestors, that.ancestors) &&
        Objects.equals(types, that.types) &&
        Objects.equals(excludedTypes, that.excludedTypes) &&
        Objects.equals(canHavePermissions, that.canHavePermissions) &&
        Objects.equals(fullNames, that.fullNames) &&
        Objects.equals(search, that.search) &&
        Objects.equals(includeDataSource, that.includeDataSource) &&
        Objects.equals(asOwner, that.asOwner) &&
        Objects.equals(canUse, that.canUse) &&
        Objects.equals(canUseForAccessControlAction, that.canUseForAccessControlAction) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(includeDeleted, that.includeDeleted) &&
        Objects.equals(dataTypes, that.dataTypes) &&
        Objects.equals(exclude, that.exclude) &&
        Objects.equals(hasTags, that.hasTags) &&
        Objects.equals(supportedDataSourceFeatures, that.supportedDataSourceFeatures) &&
        Objects.equals(canRequestAccess, that.canRequestAccess) &&
        Objects.equals(whatAbacRule, that.whatAbacRule);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSources, parents, ancestors, types, excludedTypes, canHavePermissions, fullNames, search, includeDataSource, asOwner, canUse, canUseForAccessControlAction, owners, includeDeleted, dataTypes, exclude, hasTags, supportedDataSourceFeatures, canRequestAccess, whatAbacRule);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Limit only to data objects in specific data sources.
     */
    private List<String> dataSources;

    /**
     * Limit only to data objects with given (direct) parents.
     */
    private List<String> parents;

    /**
     * Limit only to data objects with given ancestors.
     */
    private List<String> ancestors;

    /**
     * Limit only to data object with given types. Cannot be used together with the `excludedTypes` filter.
     */
    private List<String> types;

    /**
     * Do not returns data objects with the given types. Cannot be used together with the `types` filter.
     */
    private List<String> excludedTypes;

    /**
     * Only returns data objects of types that can have permissions assigned to them (e.g. this will exclude columns). This is false by default.
     */
    private Boolean canHavePermissions;

    /**
     * Filter on the full names of the data object.
     */
    private List<String> fullNames;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * If true, also data top-level data object of type `datasource` is included.
     */
    private Boolean includeDataSource;

    private Boolean asOwner;

    private Boolean canUse;

    /**
     * Used together with `canUse`: the action of the access control the data objects are selected for.
     */
    private AccessControlAction canUseForAccessControlAction;

    /**
     * Limit the data objects for which any of the given users is an owner.
     */
    private List<String> owners;

    /**
     * If true, also deleted (unknown) data objects are included.
     */
    private Boolean includeDeleted;

    /**
     * Limit to certain data types (typically for columns).
     */
    private List<String> dataTypes;

    /**
     * Excluded a fixed list of data objects.
     */
    private List<String> exclude;

    /**
     * Filters by the tags that the data object has.
     */
    private List<TagFilter> hasTags;

    private List<DataSourceFeatures> supportedDataSourceFeatures;

    private Boolean canRequestAccess;

    /**
     * Return only data objects matched by the given WHAT ABAC rule. The rule's `scope` is mandatory. ANDed with all other filter fields (e.g. `types`, `search`, `dataSources`). `permissions` / `globalPermissions` on the rule are ignored.
     */
    private WhatAbacRuleInput whatAbacRule;

    public DataObjectFilterInput build() {
      DataObjectFilterInput result = new DataObjectFilterInput();
      result.dataSources = this.dataSources;
      result.parents = this.parents;
      result.ancestors = this.ancestors;
      result.types = this.types;
      result.excludedTypes = this.excludedTypes;
      result.canHavePermissions = this.canHavePermissions;
      result.fullNames = this.fullNames;
      result.search = this.search;
      result.includeDataSource = this.includeDataSource;
      result.asOwner = this.asOwner;
      result.canUse = this.canUse;
      result.canUseForAccessControlAction = this.canUseForAccessControlAction;
      result.owners = this.owners;
      result.includeDeleted = this.includeDeleted;
      result.dataTypes = this.dataTypes;
      result.exclude = this.exclude;
      result.hasTags = this.hasTags;
      result.supportedDataSourceFeatures = this.supportedDataSourceFeatures;
      result.canRequestAccess = this.canRequestAccess;
      result.whatAbacRule = this.whatAbacRule;
      return result;
    }

    /**
     * Limit only to data objects in specific data sources.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * Limit only to data objects with given (direct) parents.
     */
    public Builder parents(List<String> parents) {
      this.parents = parents;
      return this;
    }

    /**
     * Limit only to data objects with given ancestors.
     */
    public Builder ancestors(List<String> ancestors) {
      this.ancestors = ancestors;
      return this;
    }

    /**
     * Limit only to data object with given types. Cannot be used together with the `excludedTypes` filter.
     */
    public Builder types(List<String> types) {
      this.types = types;
      return this;
    }

    /**
     * Do not returns data objects with the given types. Cannot be used together with the `types` filter.
     */
    public Builder excludedTypes(List<String> excludedTypes) {
      this.excludedTypes = excludedTypes;
      return this;
    }

    /**
     * Only returns data objects of types that can have permissions assigned to them (e.g. this will exclude columns). This is false by default.
     */
    public Builder canHavePermissions(Boolean canHavePermissions) {
      this.canHavePermissions = canHavePermissions;
      return this;
    }

    /**
     * Filter on the full names of the data object.
     */
    public Builder fullNames(List<String> fullNames) {
      this.fullNames = fullNames;
      return this;
    }

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }

    /**
     * If true, also data top-level data object of type `datasource` is included.
     */
    public Builder includeDataSource(Boolean includeDataSource) {
      this.includeDataSource = includeDataSource;
      return this;
    }

    public Builder asOwner(Boolean asOwner) {
      this.asOwner = asOwner;
      return this;
    }

    public Builder canUse(Boolean canUse) {
      this.canUse = canUse;
      return this;
    }

    /**
     * Used together with `canUse`: the action of the access control the data objects are selected for.
     */
    public Builder canUseForAccessControlAction(AccessControlAction canUseForAccessControlAction) {
      this.canUseForAccessControlAction = canUseForAccessControlAction;
      return this;
    }

    /**
     * Limit the data objects for which any of the given users is an owner.
     */
    public Builder owners(List<String> owners) {
      this.owners = owners;
      return this;
    }

    /**
     * If true, also deleted (unknown) data objects are included.
     */
    public Builder includeDeleted(Boolean includeDeleted) {
      this.includeDeleted = includeDeleted;
      return this;
    }

    /**
     * Limit to certain data types (typically for columns).
     */
    public Builder dataTypes(List<String> dataTypes) {
      this.dataTypes = dataTypes;
      return this;
    }

    /**
     * Excluded a fixed list of data objects.
     */
    public Builder exclude(List<String> exclude) {
      this.exclude = exclude;
      return this;
    }

    /**
     * Filters by the tags that the data object has.
     */
    public Builder hasTags(List<TagFilter> hasTags) {
      this.hasTags = hasTags;
      return this;
    }

    public Builder supportedDataSourceFeatures(
        List<DataSourceFeatures> supportedDataSourceFeatures) {
      this.supportedDataSourceFeatures = supportedDataSourceFeatures;
      return this;
    }

    public Builder canRequestAccess(Boolean canRequestAccess) {
      this.canRequestAccess = canRequestAccess;
      return this;
    }

    /**
     * Return only data objects matched by the given WHAT ABAC rule. The rule's `scope` is mandatory. ANDed with all other filter fields (e.g. `types`, `search`, `dataSources`). `permissions` / `globalPermissions` on the rule are ignored.
     */
    public Builder whatAbacRule(WhatAbacRuleInput whatAbacRule) {
      this.whatAbacRule = whatAbacRule;
      return this;
    }
  }
}
