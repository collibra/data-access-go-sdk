package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Defines the filter options for listing access controls. When using multiple filter options, all these options need to apply to return the item.
 */
@Generated
public class AccessControlFilterInput {
  /**
   * The actions the access controls should have.
   */
  private List<AccessControlAction> actions;

  /**
   * The states the access controls should be in.
   */
  private List<AccessControlState> states;

  /**
   * The grant categories the access control should be in.
   */
  private List<String> categories;

  /**
   * To filter on only internal or external access controls.
   */
  private Boolean external;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * To filter access controls which are linked to a specific data source. Merged with `dataSources` when both are set.
   */
  private String dataSource;

  /**
   * To filter access controls which are linked to any of the given data sources. Merged with `dataSource` when both are set.
   */
  private List<String> dataSources;

  /**
   * Only return access controls where the WHO is editable.
   */
  private Boolean canEditWho;

  /**
   * Only return access controls where the inheritance (= linking to other access controls) is editable.
   */
  private Boolean canEditInheritance;

  /**
   * Only return access controls where the WHAT is editable.
   */
  private Boolean canEditWhat;

  /**
   * Only return access controls that can receive access requests — either the role or group is internal (not externally managed) with an editable WHO, or it is SCIM-linked to a controlling group that Data Access can manage, even when it is locked or can't be internalized itself.
   */
  private Boolean canReceiveAccessRequests;

  private CanLinkFilter canLinkFrom;

  private CanLinkFilter canLinkTo;

  /**
   * Exclude this explicit list of access controls.
   */
  private List<String> exclude;

  /**
   * The source of the access control
   */
  private String source;

  /**
   * The access control must have any of the given owners (by user ID).
   */
  private List<String> owners;

  /**
   * Filter by which tags the access control needs to have.
   */
  private List<TagFilter> hasTags;

  /**
   * Only return the access controls that have the given data object in its WHAT list.
   */
  private String dataObjectInWhat;

  /**
   * Only return the access controls that have the give access control as an incoming WHO list.
   */
  private String accessControlInWhat;

  /**
   * Only return the access controls that have the given access control in their WHO list, directly or through a chain of active grants, grant variations, delegated roles and groups.
   */
  private String accessControlInWho;

  /**
   * Only return the access controls whose WHAT data objects are equal to or below the WHAT data objects of the given access control,
   * with the same semantics as `AccessControl.overlappingAccessControls`. A `FilterRule` is returned when its parent `Filter` overlaps.
   * Access controls already part of the given access control's WHAT are excluded.
   */
  private String overlappingWith;

  /**
   * Only return the access controls linked to any of the given Collibra asset IDs.
   */
  private List<String> assetIds;

  private boolean isRoleAssignableOnly = false;

  public AccessControlFilterInput() {
  }

  public AccessControlFilterInput(List<AccessControlAction> actions,
      List<AccessControlState> states, List<String> categories, Boolean external, String search,
      String dataSource, List<String> dataSources, Boolean canEditWho, Boolean canEditInheritance,
      Boolean canEditWhat, Boolean canReceiveAccessRequests, CanLinkFilter canLinkFrom,
      CanLinkFilter canLinkTo, List<String> exclude, String source, List<String> owners,
      List<TagFilter> hasTags, String dataObjectInWhat, String accessControlInWhat,
      String accessControlInWho, String overlappingWith, List<String> assetIds,
      boolean isRoleAssignableOnly) {
    this.actions = actions;
    this.states = states;
    this.categories = categories;
    this.external = external;
    this.search = search;
    this.dataSource = dataSource;
    this.dataSources = dataSources;
    this.canEditWho = canEditWho;
    this.canEditInheritance = canEditInheritance;
    this.canEditWhat = canEditWhat;
    this.canReceiveAccessRequests = canReceiveAccessRequests;
    this.canLinkFrom = canLinkFrom;
    this.canLinkTo = canLinkTo;
    this.exclude = exclude;
    this.source = source;
    this.owners = owners;
    this.hasTags = hasTags;
    this.dataObjectInWhat = dataObjectInWhat;
    this.accessControlInWhat = accessControlInWhat;
    this.accessControlInWho = accessControlInWho;
    this.overlappingWith = overlappingWith;
    this.assetIds = assetIds;
    this.isRoleAssignableOnly = isRoleAssignableOnly;
  }

  /**
   * The actions the access controls should have.
   */
  public List<AccessControlAction> getActions() {
    return actions;
  }

  public void setActions(List<AccessControlAction> actions) {
    this.actions = actions;
  }

  /**
   * The states the access controls should be in.
   */
  public List<AccessControlState> getStates() {
    return states;
  }

  public void setStates(List<AccessControlState> states) {
    this.states = states;
  }

  /**
   * The grant categories the access control should be in.
   */
  public List<String> getCategories() {
    return categories;
  }

  public void setCategories(List<String> categories) {
    this.categories = categories;
  }

  /**
   * To filter on only internal or external access controls.
   */
  public Boolean getExternal() {
    return external;
  }

  public void setExternal(Boolean external) {
    this.external = external;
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
   * To filter access controls which are linked to a specific data source. Merged with `dataSources` when both are set.
   */
  public String getDataSource() {
    return dataSource;
  }

  public void setDataSource(String dataSource) {
    this.dataSource = dataSource;
  }

  /**
   * To filter access controls which are linked to any of the given data sources. Merged with `dataSource` when both are set.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * Only return access controls where the WHO is editable.
   */
  public Boolean getCanEditWho() {
    return canEditWho;
  }

  public void setCanEditWho(Boolean canEditWho) {
    this.canEditWho = canEditWho;
  }

  /**
   * Only return access controls where the inheritance (= linking to other access controls) is editable.
   */
  public Boolean getCanEditInheritance() {
    return canEditInheritance;
  }

  public void setCanEditInheritance(Boolean canEditInheritance) {
    this.canEditInheritance = canEditInheritance;
  }

  /**
   * Only return access controls where the WHAT is editable.
   */
  public Boolean getCanEditWhat() {
    return canEditWhat;
  }

  public void setCanEditWhat(Boolean canEditWhat) {
    this.canEditWhat = canEditWhat;
  }

  /**
   * Only return access controls that can receive access requests — either the role or group is internal (not externally managed) with an editable WHO, or it is SCIM-linked to a controlling group that Data Access can manage, even when it is locked or can't be internalized itself.
   */
  public Boolean getCanReceiveAccessRequests() {
    return canReceiveAccessRequests;
  }

  public void setCanReceiveAccessRequests(Boolean canReceiveAccessRequests) {
    this.canReceiveAccessRequests = canReceiveAccessRequests;
  }

  public CanLinkFilter getCanLinkFrom() {
    return canLinkFrom;
  }

  public void setCanLinkFrom(CanLinkFilter canLinkFrom) {
    this.canLinkFrom = canLinkFrom;
  }

  public CanLinkFilter getCanLinkTo() {
    return canLinkTo;
  }

  public void setCanLinkTo(CanLinkFilter canLinkTo) {
    this.canLinkTo = canLinkTo;
  }

  /**
   * Exclude this explicit list of access controls.
   */
  public List<String> getExclude() {
    return exclude;
  }

  public void setExclude(List<String> exclude) {
    this.exclude = exclude;
  }

  /**
   * The source of the access control
   */
  public String getSource() {
    return source;
  }

  public void setSource(String source) {
    this.source = source;
  }

  /**
   * The access control must have any of the given owners (by user ID).
   */
  public List<String> getOwners() {
    return owners;
  }

  public void setOwners(List<String> owners) {
    this.owners = owners;
  }

  /**
   * Filter by which tags the access control needs to have.
   */
  public List<TagFilter> getHasTags() {
    return hasTags;
  }

  public void setHasTags(List<TagFilter> hasTags) {
    this.hasTags = hasTags;
  }

  /**
   * Only return the access controls that have the given data object in its WHAT list.
   */
  public String getDataObjectInWhat() {
    return dataObjectInWhat;
  }

  public void setDataObjectInWhat(String dataObjectInWhat) {
    this.dataObjectInWhat = dataObjectInWhat;
  }

  /**
   * Only return the access controls that have the give access control as an incoming WHO list.
   */
  public String getAccessControlInWhat() {
    return accessControlInWhat;
  }

  public void setAccessControlInWhat(String accessControlInWhat) {
    this.accessControlInWhat = accessControlInWhat;
  }

  /**
   * Only return the access controls that have the given access control in their WHO list, directly or through a chain of active grants, grant variations, delegated roles and groups.
   */
  public String getAccessControlInWho() {
    return accessControlInWho;
  }

  public void setAccessControlInWho(String accessControlInWho) {
    this.accessControlInWho = accessControlInWho;
  }

  /**
   * Only return the access controls whose WHAT data objects are equal to or below the WHAT data objects of the given access control,
   * with the same semantics as `AccessControl.overlappingAccessControls`. A `FilterRule` is returned when its parent `Filter` overlaps.
   * Access controls already part of the given access control's WHAT are excluded.
   */
  public String getOverlappingWith() {
    return overlappingWith;
  }

  public void setOverlappingWith(String overlappingWith) {
    this.overlappingWith = overlappingWith;
  }

  /**
   * Only return the access controls linked to any of the given Collibra asset IDs.
   */
  public List<String> getAssetIds() {
    return assetIds;
  }

  public void setAssetIds(List<String> assetIds) {
    this.assetIds = assetIds;
  }

  public boolean getIsRoleAssignableOnly() {
    return isRoleAssignableOnly;
  }

  public void setIsRoleAssignableOnly(boolean isRoleAssignableOnly) {
    this.isRoleAssignableOnly = isRoleAssignableOnly;
  }

  @Override
  public String toString() {
    return "AccessControlFilterInput{actions='" + actions + "', states='" + states + "', categories='" + categories + "', external='" + external + "', search='" + search + "', dataSource='" + dataSource + "', dataSources='" + dataSources + "', canEditWho='" + canEditWho + "', canEditInheritance='" + canEditInheritance + "', canEditWhat='" + canEditWhat + "', canReceiveAccessRequests='" + canReceiveAccessRequests + "', canLinkFrom='" + canLinkFrom + "', canLinkTo='" + canLinkTo + "', exclude='" + exclude + "', source='" + source + "', owners='" + owners + "', hasTags='" + hasTags + "', dataObjectInWhat='" + dataObjectInWhat + "', accessControlInWhat='" + accessControlInWhat + "', accessControlInWho='" + accessControlInWho + "', overlappingWith='" + overlappingWith + "', assetIds='" + assetIds + "', isRoleAssignableOnly='" + isRoleAssignableOnly + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFilterInput that = (AccessControlFilterInput) o;
    return Objects.equals(actions, that.actions) &&
        Objects.equals(states, that.states) &&
        Objects.equals(categories, that.categories) &&
        Objects.equals(external, that.external) &&
        Objects.equals(search, that.search) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(canEditWho, that.canEditWho) &&
        Objects.equals(canEditInheritance, that.canEditInheritance) &&
        Objects.equals(canEditWhat, that.canEditWhat) &&
        Objects.equals(canReceiveAccessRequests, that.canReceiveAccessRequests) &&
        Objects.equals(canLinkFrom, that.canLinkFrom) &&
        Objects.equals(canLinkTo, that.canLinkTo) &&
        Objects.equals(exclude, that.exclude) &&
        Objects.equals(source, that.source) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(hasTags, that.hasTags) &&
        Objects.equals(dataObjectInWhat, that.dataObjectInWhat) &&
        Objects.equals(accessControlInWhat, that.accessControlInWhat) &&
        Objects.equals(accessControlInWho, that.accessControlInWho) &&
        Objects.equals(overlappingWith, that.overlappingWith) &&
        Objects.equals(assetIds, that.assetIds) &&
        isRoleAssignableOnly == that.isRoleAssignableOnly;
  }

  @Override
  public int hashCode() {
    return Objects.hash(actions, states, categories, external, search, dataSource, dataSources, canEditWho, canEditInheritance, canEditWhat, canReceiveAccessRequests, canLinkFrom, canLinkTo, exclude, source, owners, hasTags, dataObjectInWhat, accessControlInWhat, accessControlInWho, overlappingWith, assetIds, isRoleAssignableOnly);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The actions the access controls should have.
     */
    private List<AccessControlAction> actions;

    /**
     * The states the access controls should be in.
     */
    private List<AccessControlState> states;

    /**
     * The grant categories the access control should be in.
     */
    private List<String> categories;

    /**
     * To filter on only internal or external access controls.
     */
    private Boolean external;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * To filter access controls which are linked to a specific data source. Merged with `dataSources` when both are set.
     */
    private String dataSource;

    /**
     * To filter access controls which are linked to any of the given data sources. Merged with `dataSource` when both are set.
     */
    private List<String> dataSources;

    /**
     * Only return access controls where the WHO is editable.
     */
    private Boolean canEditWho;

    /**
     * Only return access controls where the inheritance (= linking to other access controls) is editable.
     */
    private Boolean canEditInheritance;

    /**
     * Only return access controls where the WHAT is editable.
     */
    private Boolean canEditWhat;

    /**
     * Only return access controls that can receive access requests — either the role or group is internal (not externally managed) with an editable WHO, or it is SCIM-linked to a controlling group that Data Access can manage, even when it is locked or can't be internalized itself.
     */
    private Boolean canReceiveAccessRequests;

    private CanLinkFilter canLinkFrom;

    private CanLinkFilter canLinkTo;

    /**
     * Exclude this explicit list of access controls.
     */
    private List<String> exclude;

    /**
     * The source of the access control
     */
    private String source;

    /**
     * The access control must have any of the given owners (by user ID).
     */
    private List<String> owners;

    /**
     * Filter by which tags the access control needs to have.
     */
    private List<TagFilter> hasTags;

    /**
     * Only return the access controls that have the given data object in its WHAT list.
     */
    private String dataObjectInWhat;

    /**
     * Only return the access controls that have the give access control as an incoming WHO list.
     */
    private String accessControlInWhat;

    /**
     * Only return the access controls that have the given access control in their WHO list, directly or through a chain of active grants, grant variations, delegated roles and groups.
     */
    private String accessControlInWho;

    /**
     * Only return the access controls whose WHAT data objects are equal to or below the WHAT data objects of the given access control,
     * with the same semantics as `AccessControl.overlappingAccessControls`. A `FilterRule` is returned when its parent `Filter` overlaps.
     * Access controls already part of the given access control's WHAT are excluded.
     */
    private String overlappingWith;

    /**
     * Only return the access controls linked to any of the given Collibra asset IDs.
     */
    private List<String> assetIds;

    private boolean isRoleAssignableOnly = false;

    public AccessControlFilterInput build() {
      AccessControlFilterInput result = new AccessControlFilterInput();
      result.actions = this.actions;
      result.states = this.states;
      result.categories = this.categories;
      result.external = this.external;
      result.search = this.search;
      result.dataSource = this.dataSource;
      result.dataSources = this.dataSources;
      result.canEditWho = this.canEditWho;
      result.canEditInheritance = this.canEditInheritance;
      result.canEditWhat = this.canEditWhat;
      result.canReceiveAccessRequests = this.canReceiveAccessRequests;
      result.canLinkFrom = this.canLinkFrom;
      result.canLinkTo = this.canLinkTo;
      result.exclude = this.exclude;
      result.source = this.source;
      result.owners = this.owners;
      result.hasTags = this.hasTags;
      result.dataObjectInWhat = this.dataObjectInWhat;
      result.accessControlInWhat = this.accessControlInWhat;
      result.accessControlInWho = this.accessControlInWho;
      result.overlappingWith = this.overlappingWith;
      result.assetIds = this.assetIds;
      result.isRoleAssignableOnly = this.isRoleAssignableOnly;
      return result;
    }

    /**
     * The actions the access controls should have.
     */
    public Builder actions(List<AccessControlAction> actions) {
      this.actions = actions;
      return this;
    }

    /**
     * The states the access controls should be in.
     */
    public Builder states(List<AccessControlState> states) {
      this.states = states;
      return this;
    }

    /**
     * The grant categories the access control should be in.
     */
    public Builder categories(List<String> categories) {
      this.categories = categories;
      return this;
    }

    /**
     * To filter on only internal or external access controls.
     */
    public Builder external(Boolean external) {
      this.external = external;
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
     * To filter access controls which are linked to a specific data source. Merged with `dataSources` when both are set.
     */
    public Builder dataSource(String dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    /**
     * To filter access controls which are linked to any of the given data sources. Merged with `dataSource` when both are set.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * Only return access controls where the WHO is editable.
     */
    public Builder canEditWho(Boolean canEditWho) {
      this.canEditWho = canEditWho;
      return this;
    }

    /**
     * Only return access controls where the inheritance (= linking to other access controls) is editable.
     */
    public Builder canEditInheritance(Boolean canEditInheritance) {
      this.canEditInheritance = canEditInheritance;
      return this;
    }

    /**
     * Only return access controls where the WHAT is editable.
     */
    public Builder canEditWhat(Boolean canEditWhat) {
      this.canEditWhat = canEditWhat;
      return this;
    }

    /**
     * Only return access controls that can receive access requests — either the role or group is internal (not externally managed) with an editable WHO, or it is SCIM-linked to a controlling group that Data Access can manage, even when it is locked or can't be internalized itself.
     */
    public Builder canReceiveAccessRequests(Boolean canReceiveAccessRequests) {
      this.canReceiveAccessRequests = canReceiveAccessRequests;
      return this;
    }

    public Builder canLinkFrom(CanLinkFilter canLinkFrom) {
      this.canLinkFrom = canLinkFrom;
      return this;
    }

    public Builder canLinkTo(CanLinkFilter canLinkTo) {
      this.canLinkTo = canLinkTo;
      return this;
    }

    /**
     * Exclude this explicit list of access controls.
     */
    public Builder exclude(List<String> exclude) {
      this.exclude = exclude;
      return this;
    }

    /**
     * The source of the access control
     */
    public Builder source(String source) {
      this.source = source;
      return this;
    }

    /**
     * The access control must have any of the given owners (by user ID).
     */
    public Builder owners(List<String> owners) {
      this.owners = owners;
      return this;
    }

    /**
     * Filter by which tags the access control needs to have.
     */
    public Builder hasTags(List<TagFilter> hasTags) {
      this.hasTags = hasTags;
      return this;
    }

    /**
     * Only return the access controls that have the given data object in its WHAT list.
     */
    public Builder dataObjectInWhat(String dataObjectInWhat) {
      this.dataObjectInWhat = dataObjectInWhat;
      return this;
    }

    /**
     * Only return the access controls that have the give access control as an incoming WHO list.
     */
    public Builder accessControlInWhat(String accessControlInWhat) {
      this.accessControlInWhat = accessControlInWhat;
      return this;
    }

    /**
     * Only return the access controls that have the given access control in their WHO list, directly or through a chain of active grants, grant variations, delegated roles and groups.
     */
    public Builder accessControlInWho(String accessControlInWho) {
      this.accessControlInWho = accessControlInWho;
      return this;
    }

    /**
     * Only return the access controls whose WHAT data objects are equal to or below the WHAT data objects of the given access control,
     * with the same semantics as `AccessControl.overlappingAccessControls`. A `FilterRule` is returned when its parent `Filter` overlaps.
     * Access controls already part of the given access control's WHAT are excluded.
     */
    public Builder overlappingWith(String overlappingWith) {
      this.overlappingWith = overlappingWith;
      return this;
    }

    /**
     * Only return the access controls linked to any of the given Collibra asset IDs.
     */
    public Builder assetIds(List<String> assetIds) {
      this.assetIds = assetIds;
      return this;
    }

    public Builder isRoleAssignableOnly(boolean isRoleAssignableOnly) {
      this.isRoleAssignableOnly = isRoleAssignableOnly;
      return this;
    }
  }
}
