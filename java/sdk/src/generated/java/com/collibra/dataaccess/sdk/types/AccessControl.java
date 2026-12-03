package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents an access control object in the system. An access control is the abstract model representing grants, masks, filters and groups (determined by the `action` field).
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControl implements AccessControlMatchSideEffectWhoItem,
    AccessControlResult,
    AccessControlWithOptionalAccessRequestsResult,
    AccessRequestAssigneeIdentity,
    AccessRequestStepResult,
    AccessWhoItemItem,
    DeleteDelegatedRoleResult,
    GraphItem,
    IssueEntity,
    NextHopToUserResult,
    RoleAssignmentOn,
    RoleAssignmentTo,
    SearchItem {
  /**
   * Unique identifier of the access control.
   */
  private String id;

  /**
   * Timestamp when the access control was created.
   */
  private Instant createdAt;

  /**
   * Timestamp when the access control was last modified.
   */
  private Instant modifiedAt;

  /**
   * In case the access control is a grant (action), this contains the grant category (determining the behavior of the grant).
   */
  private GrantCategory category;

  private List<ApplicationPermission> currentPermissions;

  /**
   * Name of the access control.
   */
  private String name;

  /**
   * Naming hint for the access control, used for generating the actual names in target systems.
   */
  private String namingHint;

  /**
   * State of the access control.
   */
  private AccessControlState state;

  /**
   * Action of the access control to determine if it is a grant, mask, filter or group.
   */
  private AccessControlAction action;

  /**
   * Detailed description of the access control.
   */
  private String description;

  /**
   * Source defines the source of the access control, if managed by third party tool.
   */
  private String source;

  /**
   * The linked Collibra asset (e.g. Data Product Port, Data Set) associated with this access control.
   */
  private RoleAssetLink roleAssetLink;

  /**
   * The list of ABAC rules for calculating the WHO items dynamically.
   */
  private List<WhoAbacRule> whoAbacRules;

  /**
   * The list of ABAC rules for calculating the WHAT items dynamically.
   */
  private List<WhatAbacRule> whatAbacRules;

  /**
   * Retrieves the scope Data Objects for a specific WHAT ABAC rule.
   */
  private DataObjectConnectionResult whatAbacScope;

  /**
   * The policy rule as a string. This is used only for certain cases, like imported row-level filters and column masks or for row-level filters that are implemented like this.
   */
  private String policyRule;

  /**
   * Indicates whether the access control is managed externally (in the Data Source) or internally (in the Collibra Data Access application).
   */
  private boolean external;

  /**
   * For externally managed access controls, indicates whether the access control cannot be internalized.
   */
  private boolean notInternalizable;

  /**
   * When true, the access control is eligible for automatic soft-deletion once its last static WHO-link is removed. Cannot be set on Mask or Filter actions.
   */
  private Boolean _volatile;

  /**
   * The list of locks that are configured on this access control. Locks can be used to prevent editing certain parts of the access control, typically because they are managed outside of Collibra Data Access and so should be imported from instead of exported to the data source). 
   */
  private List<AccessControlLockData> locks;

  /**
   * Indicates if this external access control is complete, meaning that all linked entities are knows in Collibra Data Access. If an imported access control is incomplete, information will be lost when internalizing the access control, because only the known entities will be kept.
   */
  private Boolean complete;

  /**
   * For access controls with `action=Filter`, this contains the boolean expression determining the filter criteria.
   */
  private DataComparisonExpression filterCriteria;

  /**
   * For large updates to the access control, some changes may be handled asynchronously in the background. This field indicates the number of pending updates still being processed.
   */
  private int pendingUpdates;

  /**
   * Returns true is the given entity is part of the WHO items of this access control (excluding promises). If entityId is not set, the current user will be used.
   */
  private Boolean entityPartOfWho;

  /**
   * Returns details about the given entity being part of the WHO items of this access control (excluding promises). If entityId is not set, the current user will be used.
   */
  private AccessWhoItem entityPartOfWhoDetails;

  /**
   * Returns true if there is an available promise for the given entity on this access control. If entityId is not set, the current user will be used.
   */
  private PromiseDetailsResult availablePromise;

  /**
   * Lists the access controls that this access control (group) can request access to.
   */
  private PromiseDetailsConnectionResult availablePromises;

  /**
   * Retrieves the WHO items for this access control. When `unpack` is set to true, this will return all the users that are part of the WHO items, including those coming through inheritance (of grants or groups). When unpacking, deleted/inactive access controls in the inheritance chain never propagate access and are always skipped. By default, access controls whose type is not Grant, GrantVariation or Group (i.e. Mask, Filter, FilterRule) are also skipped.
   */
  private AccessWhoItemConnectionResult who;

  /**
   * Retrieves the number of WHO items for this access control. When `unpack` is set to true, this will return the number of (unique) users that are part of the WHO items, including those coming through inheritance of upstream grants and groups). When unpacking, deleted/inactive access controls in the inheritance chain never propagate access and are always skipped. By default, access controls whose type is not Grant, GrantVariation or Group (i.e. Mask, Filter, FilterRule) are also skipped.
   */
  private Count numberOfWho;

  private DataSourceShareConnectionResult whoDataSourcesAndShares;

  private AccessWhoItemConnectionResult whoList;

  private AccessWhoItemConnectionResult whoUsers;

  private AccessWhoItemConnectionResult whoUnpackedUsers;

  private AccessWhoItemConnectionResult whoAccessControls;

  private AccessWhoItemConnectionResult whoRecipients;

  private Count numberOfWhoUsers;

  private Count numberOfWhoUnpackedUsers;

  private Count numberOfWhoAccessControls;

  private Count numberOfWhoDataSources;

  private Count numberOfWhoRecipients;

  private Count numberOfWhoItems;

  /**
   * If true, it indicates that the who of this access control couldn't be parsed on import
   */
  private boolean whoUnknown;

  /**
   * Retrieves the WHAT data objects which are directly linked to this access control.
   */
  private AccessWhatDataObjectItemConnectionResult whatDataObjects;

  /**
   * Retrieves the WHAT data objects which are linked to this access control either directly or through inheritance from downstream grants.
   */
  private AccessWhatDataObjectItemConnectionResult whatUnpackedDataObjects;

  /**
   * Retrieves the access controls which are in the WHAT list of this access control. This basically means that this access control is in the WHO list of those access controls.
   */
  private AccessWhatAccessControlItemConnectionResult whatAccessControls;

  /**
   * Retrieves the number of WHAT data objects which are directly linked to this access control. Data Objects related through ABAC rules are excluded.
   */
  private Count numberOfDataObjects;

  /**
   * Retrieves the number of WHAT data objects which are linked to this access control either directly or through inheritance from downstream grants. Data Objects related through ABAC rules are included.
   */
  private Count numberOfUnpackedDataObjects;

  /**
   * Retrieves the usable data objects that this access control gives access to, either directly, through inheritance from downstream grants, or by inheriting from a granted parent data object. Reflects the live graph, so it can differ briefly from the Insights access metric, which is calculated periodically.
   */
  private UsableAccessItemConnectionResult usableDataObjects;

  /**
   * Retrieves the number of usable data objects that this access control gives access to.
   */
  private Count numberOfUsableDataObjects;

  /**
   * Retrieves the number of access controls which are in the WHAT list of this access control.
   */
  private Count numberOfWhatAccessControls;

  /**
   * If true, it indicates that the what of this access control couldn't be parsed on import
   */
  private boolean whatUnknown;

  /**
   * Retrieves the data sources that this access control will get deployed to.
   */
  private List<DataSource> dataSources;

  /**
   * Retrieves synchronization information for each linked data source.
   */
  private List<SyncData> syncData;

  /**
   * Retrieves the aggregated sync status for this access control across all linked data sources.
   */
  private SyncStatus syncStatus;

  /**
   * Aggregated ABAC recalculation status across the WHO and WHAT scopes. Returns NotApplicable for external access controls or access controls without ABAC rules.
   */
  private AbacCalculationStatus abacCalculationStatus;

  /**
   * Retrieves the permissions this access control (grant) provides on a specific data object.
   */
  private AccessPermissionsResult permissionsOnDataObject;

  /**
   * Get the validity date for a specific data object in the WHAT items of this access control.. This only works for grants of category Direct Access.
   */
  private Instant validityForDataObject;

  /**
   * Retrieves the validity date for a specific user in the WHO items of this access control.
   */
  private Instant validityForUser;

  /**
   * Retrieves the validity date for a specific access control in the WHO items of this access control.
   */
  private Instant validityForAccessControl;

  private NextHopToUserResult nextHopToUser;

  private NextHopToDataObjectResult nextHopToDataObject;

  private AccessControlMaskDetailConnectionResult maskDetails;

  private AccessControlFilterDetailConnectionResult filterDetails;

  /**
   * Same as `filterDetails` but grouped by filter: one entry per applicable filter, each exposing the filter, its applicable filter rules and a paginated list of the tables it applies to.
   */
  private AccessControlFilterGroupConnectionResult groupedFilterDetails;

  private Boolean hasFilterOverride;

  /**
   * Retrieves the access controls whose WHAT data objects overlap (equal or sit below) the WHAT data objects of this access control. WHO-agnostic: it lists the access controls that could apply to the items of this access control, independent of any beneficiary. Typically used to surface the masks, filters or shares available for the items of a grant. Access controls already part of this AC's own WHAT are excluded.
   */
  private AccessControlConnectionResult overlappingAccessControls;

  private RoleAssignmentConnectionResult roleAssignments;

  /**
   * Retrieves the owners of this access control. By default (if `filter` is not set), only manually-assigned (deletable) owners are returned; pass `filter: { sources: [Manual, DerivedFromCollibra, DerivedOther] }` to also include owners derived from a source system's configuration.
   */
  private List<RoleAssignmentTo> owners;

  /**
   * Retrieves the owners of this access control, each paired with the source(s) it was assigned from.
   */
  private RoleOwnerAssignmentConnectionResult ownerAssignments;

  private AccessGraphResult accessGraphToUser;

  private AccessGraphResult accessGraphToAccessControl;

  private DataUsageConnectionResult usageInsightsByWhoItem;

  /**
   * The insights of this access control on earlier days. Up to 90 points, so request it for the rows on screen.
   */
  private AccessControlInsightsHistoryResult insightsHistory;

  /**
   * Retrieves the audit log entries for this access control.
   */
  private AuditDiffLogConnectionResult audit;

  private WhatSimulationResultOverview simulateWhatAbacRuleSummary;

  private WhoSimulationResultOverview simulateWhoAbacRuleSummary;

  /**
   * Retrieves the tags linked to this access control.
   */
  private TagConnectionResult tags;

  private DataObjectResult commonWhatDataObject;

  /**
   * Columns present on every WHAT data object of a filter, matched by name, sorted by name.
   * ABAC-resolved data objects are included once their scope has settled to UpToDate; while
   * Recalculating or Failed, only the statically-picked ones count. Empty for non-filter access
   * controls or when there is nothing to intersect — clients should fall back to free-text column
   * entry.
   */
  private CommonWhatColumnConnectionResult commonWhatColumns;

  public AccessControl() {
  }

  public AccessControl(String id, Instant createdAt, Instant modifiedAt, GrantCategory category,
      List<ApplicationPermission> currentPermissions, String name, String namingHint,
      AccessControlState state, AccessControlAction action, String description, String source,
      RoleAssetLink roleAssetLink, List<WhoAbacRule> whoAbacRules, List<WhatAbacRule> whatAbacRules,
      DataObjectConnectionResult whatAbacScope, String policyRule, boolean external,
      boolean notInternalizable, Boolean _volatile, List<AccessControlLockData> locks,
      Boolean complete, DataComparisonExpression filterCriteria, int pendingUpdates,
      Boolean entityPartOfWho, AccessWhoItem entityPartOfWhoDetails,
      PromiseDetailsResult availablePromise, PromiseDetailsConnectionResult availablePromises,
      AccessWhoItemConnectionResult who, Count numberOfWho,
      DataSourceShareConnectionResult whoDataSourcesAndShares,
      AccessWhoItemConnectionResult whoList, AccessWhoItemConnectionResult whoUsers,
      AccessWhoItemConnectionResult whoUnpackedUsers,
      AccessWhoItemConnectionResult whoAccessControls, AccessWhoItemConnectionResult whoRecipients,
      Count numberOfWhoUsers, Count numberOfWhoUnpackedUsers, Count numberOfWhoAccessControls,
      Count numberOfWhoDataSources, Count numberOfWhoRecipients, Count numberOfWhoItems,
      boolean whoUnknown, AccessWhatDataObjectItemConnectionResult whatDataObjects,
      AccessWhatDataObjectItemConnectionResult whatUnpackedDataObjects,
      AccessWhatAccessControlItemConnectionResult whatAccessControls, Count numberOfDataObjects,
      Count numberOfUnpackedDataObjects, UsableAccessItemConnectionResult usableDataObjects,
      Count numberOfUsableDataObjects, Count numberOfWhatAccessControls, boolean whatUnknown,
      List<DataSource> dataSources, List<SyncData> syncData, SyncStatus syncStatus,
      AbacCalculationStatus abacCalculationStatus, AccessPermissionsResult permissionsOnDataObject,
      Instant validityForDataObject, Instant validityForUser, Instant validityForAccessControl,
      NextHopToUserResult nextHopToUser, NextHopToDataObjectResult nextHopToDataObject,
      AccessControlMaskDetailConnectionResult maskDetails,
      AccessControlFilterDetailConnectionResult filterDetails,
      AccessControlFilterGroupConnectionResult groupedFilterDetails, Boolean hasFilterOverride,
      AccessControlConnectionResult overlappingAccessControls,
      RoleAssignmentConnectionResult roleAssignments, List<RoleAssignmentTo> owners,
      RoleOwnerAssignmentConnectionResult ownerAssignments, AccessGraphResult accessGraphToUser,
      AccessGraphResult accessGraphToAccessControl,
      DataUsageConnectionResult usageInsightsByWhoItem,
      AccessControlInsightsHistoryResult insightsHistory, AuditDiffLogConnectionResult audit,
      WhatSimulationResultOverview simulateWhatAbacRuleSummary,
      WhoSimulationResultOverview simulateWhoAbacRuleSummary, TagConnectionResult tags,
      DataObjectResult commonWhatDataObject, CommonWhatColumnConnectionResult commonWhatColumns) {
    this.id = id;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.category = category;
    this.currentPermissions = currentPermissions;
    this.name = name;
    this.namingHint = namingHint;
    this.state = state;
    this.action = action;
    this.description = description;
    this.source = source;
    this.roleAssetLink = roleAssetLink;
    this.whoAbacRules = whoAbacRules;
    this.whatAbacRules = whatAbacRules;
    this.whatAbacScope = whatAbacScope;
    this.policyRule = policyRule;
    this.external = external;
    this.notInternalizable = notInternalizable;
    this._volatile = _volatile;
    this.locks = locks;
    this.complete = complete;
    this.filterCriteria = filterCriteria;
    this.pendingUpdates = pendingUpdates;
    this.entityPartOfWho = entityPartOfWho;
    this.entityPartOfWhoDetails = entityPartOfWhoDetails;
    this.availablePromise = availablePromise;
    this.availablePromises = availablePromises;
    this.who = who;
    this.numberOfWho = numberOfWho;
    this.whoDataSourcesAndShares = whoDataSourcesAndShares;
    this.whoList = whoList;
    this.whoUsers = whoUsers;
    this.whoUnpackedUsers = whoUnpackedUsers;
    this.whoAccessControls = whoAccessControls;
    this.whoRecipients = whoRecipients;
    this.numberOfWhoUsers = numberOfWhoUsers;
    this.numberOfWhoUnpackedUsers = numberOfWhoUnpackedUsers;
    this.numberOfWhoAccessControls = numberOfWhoAccessControls;
    this.numberOfWhoDataSources = numberOfWhoDataSources;
    this.numberOfWhoRecipients = numberOfWhoRecipients;
    this.numberOfWhoItems = numberOfWhoItems;
    this.whoUnknown = whoUnknown;
    this.whatDataObjects = whatDataObjects;
    this.whatUnpackedDataObjects = whatUnpackedDataObjects;
    this.whatAccessControls = whatAccessControls;
    this.numberOfDataObjects = numberOfDataObjects;
    this.numberOfUnpackedDataObjects = numberOfUnpackedDataObjects;
    this.usableDataObjects = usableDataObjects;
    this.numberOfUsableDataObjects = numberOfUsableDataObjects;
    this.numberOfWhatAccessControls = numberOfWhatAccessControls;
    this.whatUnknown = whatUnknown;
    this.dataSources = dataSources;
    this.syncData = syncData;
    this.syncStatus = syncStatus;
    this.abacCalculationStatus = abacCalculationStatus;
    this.permissionsOnDataObject = permissionsOnDataObject;
    this.validityForDataObject = validityForDataObject;
    this.validityForUser = validityForUser;
    this.validityForAccessControl = validityForAccessControl;
    this.nextHopToUser = nextHopToUser;
    this.nextHopToDataObject = nextHopToDataObject;
    this.maskDetails = maskDetails;
    this.filterDetails = filterDetails;
    this.groupedFilterDetails = groupedFilterDetails;
    this.hasFilterOverride = hasFilterOverride;
    this.overlappingAccessControls = overlappingAccessControls;
    this.roleAssignments = roleAssignments;
    this.owners = owners;
    this.ownerAssignments = ownerAssignments;
    this.accessGraphToUser = accessGraphToUser;
    this.accessGraphToAccessControl = accessGraphToAccessControl;
    this.usageInsightsByWhoItem = usageInsightsByWhoItem;
    this.insightsHistory = insightsHistory;
    this.audit = audit;
    this.simulateWhatAbacRuleSummary = simulateWhatAbacRuleSummary;
    this.simulateWhoAbacRuleSummary = simulateWhoAbacRuleSummary;
    this.tags = tags;
    this.commonWhatDataObject = commonWhatDataObject;
    this.commonWhatColumns = commonWhatColumns;
  }

  /**
   * Unique identifier of the access control.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Timestamp when the access control was created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * Timestamp when the access control was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  /**
   * In case the access control is a grant (action), this contains the grant category (determining the behavior of the grant).
   */
  public GrantCategory getCategory() {
    return category;
  }

  public void setCategory(GrantCategory category) {
    this.category = category;
  }

  public List<ApplicationPermission> getCurrentPermissions() {
    return currentPermissions;
  }

  public void setCurrentPermissions(List<ApplicationPermission> currentPermissions) {
    this.currentPermissions = currentPermissions;
  }

  /**
   * Name of the access control.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * Naming hint for the access control, used for generating the actual names in target systems.
   */
  public String getNamingHint() {
    return namingHint;
  }

  public void setNamingHint(String namingHint) {
    this.namingHint = namingHint;
  }

  /**
   * State of the access control.
   */
  public AccessControlState getState() {
    return state;
  }

  public void setState(AccessControlState state) {
    this.state = state;
  }

  /**
   * Action of the access control to determine if it is a grant, mask, filter or group.
   */
  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  /**
   * Detailed description of the access control.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * Source defines the source of the access control, if managed by third party tool.
   */
  public String getSource() {
    return source;
  }

  public void setSource(String source) {
    this.source = source;
  }

  /**
   * The linked Collibra asset (e.g. Data Product Port, Data Set) associated with this access control.
   */
  public RoleAssetLink getRoleAssetLink() {
    return roleAssetLink;
  }

  public void setRoleAssetLink(RoleAssetLink roleAssetLink) {
    this.roleAssetLink = roleAssetLink;
  }

  /**
   * The list of ABAC rules for calculating the WHO items dynamically.
   */
  public List<WhoAbacRule> getWhoAbacRules() {
    return whoAbacRules;
  }

  public void setWhoAbacRules(List<WhoAbacRule> whoAbacRules) {
    this.whoAbacRules = whoAbacRules;
  }

  /**
   * The list of ABAC rules for calculating the WHAT items dynamically.
   */
  public List<WhatAbacRule> getWhatAbacRules() {
    return whatAbacRules;
  }

  public void setWhatAbacRules(List<WhatAbacRule> whatAbacRules) {
    this.whatAbacRules = whatAbacRules;
  }

  /**
   * Retrieves the scope Data Objects for a specific WHAT ABAC rule.
   */
  public DataObjectConnectionResult getWhatAbacScope() {
    return whatAbacScope;
  }

  public void setWhatAbacScope(DataObjectConnectionResult whatAbacScope) {
    this.whatAbacScope = whatAbacScope;
  }

  /**
   * The policy rule as a string. This is used only for certain cases, like imported row-level filters and column masks or for row-level filters that are implemented like this.
   */
  public String getPolicyRule() {
    return policyRule;
  }

  public void setPolicyRule(String policyRule) {
    this.policyRule = policyRule;
  }

  /**
   * Indicates whether the access control is managed externally (in the Data Source) or internally (in the Collibra Data Access application).
   */
  public boolean getExternal() {
    return external;
  }

  public void setExternal(boolean external) {
    this.external = external;
  }

  /**
   * For externally managed access controls, indicates whether the access control cannot be internalized.
   */
  public boolean getNotInternalizable() {
    return notInternalizable;
  }

  public void setNotInternalizable(boolean notInternalizable) {
    this.notInternalizable = notInternalizable;
  }

  /**
   * When true, the access control is eligible for automatic soft-deletion once its last static WHO-link is removed. Cannot be set on Mask or Filter actions.
   */
  public Boolean getVolatile() {
    return _volatile;
  }

  public void setVolatile(Boolean _volatile) {
    this._volatile = _volatile;
  }

  /**
   * The list of locks that are configured on this access control. Locks can be used to prevent editing certain parts of the access control, typically because they are managed outside of Collibra Data Access and so should be imported from instead of exported to the data source). 
   */
  public List<AccessControlLockData> getLocks() {
    return locks;
  }

  public void setLocks(List<AccessControlLockData> locks) {
    this.locks = locks;
  }

  /**
   * Indicates if this external access control is complete, meaning that all linked entities are knows in Collibra Data Access. If an imported access control is incomplete, information will be lost when internalizing the access control, because only the known entities will be kept.
   */
  public Boolean getComplete() {
    return complete;
  }

  public void setComplete(Boolean complete) {
    this.complete = complete;
  }

  /**
   * For access controls with `action=Filter`, this contains the boolean expression determining the filter criteria.
   */
  public DataComparisonExpression getFilterCriteria() {
    return filterCriteria;
  }

  public void setFilterCriteria(DataComparisonExpression filterCriteria) {
    this.filterCriteria = filterCriteria;
  }

  /**
   * For large updates to the access control, some changes may be handled asynchronously in the background. This field indicates the number of pending updates still being processed.
   */
  public int getPendingUpdates() {
    return pendingUpdates;
  }

  public void setPendingUpdates(int pendingUpdates) {
    this.pendingUpdates = pendingUpdates;
  }

  /**
   * Returns true is the given entity is part of the WHO items of this access control (excluding promises). If entityId is not set, the current user will be used.
   */
  public Boolean getEntityPartOfWho() {
    return entityPartOfWho;
  }

  public void setEntityPartOfWho(Boolean entityPartOfWho) {
    this.entityPartOfWho = entityPartOfWho;
  }

  /**
   * Returns details about the given entity being part of the WHO items of this access control (excluding promises). If entityId is not set, the current user will be used.
   */
  public AccessWhoItem getEntityPartOfWhoDetails() {
    return entityPartOfWhoDetails;
  }

  public void setEntityPartOfWhoDetails(AccessWhoItem entityPartOfWhoDetails) {
    this.entityPartOfWhoDetails = entityPartOfWhoDetails;
  }

  /**
   * Returns true if there is an available promise for the given entity on this access control. If entityId is not set, the current user will be used.
   */
  public PromiseDetailsResult getAvailablePromise() {
    return availablePromise;
  }

  public void setAvailablePromise(PromiseDetailsResult availablePromise) {
    this.availablePromise = availablePromise;
  }

  /**
   * Lists the access controls that this access control (group) can request access to.
   */
  public PromiseDetailsConnectionResult getAvailablePromises() {
    return availablePromises;
  }

  public void setAvailablePromises(PromiseDetailsConnectionResult availablePromises) {
    this.availablePromises = availablePromises;
  }

  /**
   * Retrieves the WHO items for this access control. When `unpack` is set to true, this will return all the users that are part of the WHO items, including those coming through inheritance (of grants or groups). When unpacking, deleted/inactive access controls in the inheritance chain never propagate access and are always skipped. By default, access controls whose type is not Grant, GrantVariation or Group (i.e. Mask, Filter, FilterRule) are also skipped.
   */
  public AccessWhoItemConnectionResult getWho() {
    return who;
  }

  public void setWho(AccessWhoItemConnectionResult who) {
    this.who = who;
  }

  /**
   * Retrieves the number of WHO items for this access control. When `unpack` is set to true, this will return the number of (unique) users that are part of the WHO items, including those coming through inheritance of upstream grants and groups). When unpacking, deleted/inactive access controls in the inheritance chain never propagate access and are always skipped. By default, access controls whose type is not Grant, GrantVariation or Group (i.e. Mask, Filter, FilterRule) are also skipped.
   */
  public Count getNumberOfWho() {
    return numberOfWho;
  }

  public void setNumberOfWho(Count numberOfWho) {
    this.numberOfWho = numberOfWho;
  }

  public DataSourceShareConnectionResult getWhoDataSourcesAndShares() {
    return whoDataSourcesAndShares;
  }

  public void setWhoDataSourcesAndShares(DataSourceShareConnectionResult whoDataSourcesAndShares) {
    this.whoDataSourcesAndShares = whoDataSourcesAndShares;
  }

  public AccessWhoItemConnectionResult getWhoList() {
    return whoList;
  }

  public void setWhoList(AccessWhoItemConnectionResult whoList) {
    this.whoList = whoList;
  }

  public AccessWhoItemConnectionResult getWhoUsers() {
    return whoUsers;
  }

  public void setWhoUsers(AccessWhoItemConnectionResult whoUsers) {
    this.whoUsers = whoUsers;
  }

  public AccessWhoItemConnectionResult getWhoUnpackedUsers() {
    return whoUnpackedUsers;
  }

  public void setWhoUnpackedUsers(AccessWhoItemConnectionResult whoUnpackedUsers) {
    this.whoUnpackedUsers = whoUnpackedUsers;
  }

  public AccessWhoItemConnectionResult getWhoAccessControls() {
    return whoAccessControls;
  }

  public void setWhoAccessControls(AccessWhoItemConnectionResult whoAccessControls) {
    this.whoAccessControls = whoAccessControls;
  }

  public AccessWhoItemConnectionResult getWhoRecipients() {
    return whoRecipients;
  }

  public void setWhoRecipients(AccessWhoItemConnectionResult whoRecipients) {
    this.whoRecipients = whoRecipients;
  }

  public Count getNumberOfWhoUsers() {
    return numberOfWhoUsers;
  }

  public void setNumberOfWhoUsers(Count numberOfWhoUsers) {
    this.numberOfWhoUsers = numberOfWhoUsers;
  }

  public Count getNumberOfWhoUnpackedUsers() {
    return numberOfWhoUnpackedUsers;
  }

  public void setNumberOfWhoUnpackedUsers(Count numberOfWhoUnpackedUsers) {
    this.numberOfWhoUnpackedUsers = numberOfWhoUnpackedUsers;
  }

  public Count getNumberOfWhoAccessControls() {
    return numberOfWhoAccessControls;
  }

  public void setNumberOfWhoAccessControls(Count numberOfWhoAccessControls) {
    this.numberOfWhoAccessControls = numberOfWhoAccessControls;
  }

  public Count getNumberOfWhoDataSources() {
    return numberOfWhoDataSources;
  }

  public void setNumberOfWhoDataSources(Count numberOfWhoDataSources) {
    this.numberOfWhoDataSources = numberOfWhoDataSources;
  }

  public Count getNumberOfWhoRecipients() {
    return numberOfWhoRecipients;
  }

  public void setNumberOfWhoRecipients(Count numberOfWhoRecipients) {
    this.numberOfWhoRecipients = numberOfWhoRecipients;
  }

  public Count getNumberOfWhoItems() {
    return numberOfWhoItems;
  }

  public void setNumberOfWhoItems(Count numberOfWhoItems) {
    this.numberOfWhoItems = numberOfWhoItems;
  }

  /**
   * If true, it indicates that the who of this access control couldn't be parsed on import
   */
  public boolean getWhoUnknown() {
    return whoUnknown;
  }

  public void setWhoUnknown(boolean whoUnknown) {
    this.whoUnknown = whoUnknown;
  }

  /**
   * Retrieves the WHAT data objects which are directly linked to this access control.
   */
  public AccessWhatDataObjectItemConnectionResult getWhatDataObjects() {
    return whatDataObjects;
  }

  public void setWhatDataObjects(AccessWhatDataObjectItemConnectionResult whatDataObjects) {
    this.whatDataObjects = whatDataObjects;
  }

  /**
   * Retrieves the WHAT data objects which are linked to this access control either directly or through inheritance from downstream grants.
   */
  public AccessWhatDataObjectItemConnectionResult getWhatUnpackedDataObjects() {
    return whatUnpackedDataObjects;
  }

  public void setWhatUnpackedDataObjects(
      AccessWhatDataObjectItemConnectionResult whatUnpackedDataObjects) {
    this.whatUnpackedDataObjects = whatUnpackedDataObjects;
  }

  /**
   * Retrieves the access controls which are in the WHAT list of this access control. This basically means that this access control is in the WHO list of those access controls.
   */
  public AccessWhatAccessControlItemConnectionResult getWhatAccessControls() {
    return whatAccessControls;
  }

  public void setWhatAccessControls(
      AccessWhatAccessControlItemConnectionResult whatAccessControls) {
    this.whatAccessControls = whatAccessControls;
  }

  /**
   * Retrieves the number of WHAT data objects which are directly linked to this access control. Data Objects related through ABAC rules are excluded.
   */
  public Count getNumberOfDataObjects() {
    return numberOfDataObjects;
  }

  public void setNumberOfDataObjects(Count numberOfDataObjects) {
    this.numberOfDataObjects = numberOfDataObjects;
  }

  /**
   * Retrieves the number of WHAT data objects which are linked to this access control either directly or through inheritance from downstream grants. Data Objects related through ABAC rules are included.
   */
  public Count getNumberOfUnpackedDataObjects() {
    return numberOfUnpackedDataObjects;
  }

  public void setNumberOfUnpackedDataObjects(Count numberOfUnpackedDataObjects) {
    this.numberOfUnpackedDataObjects = numberOfUnpackedDataObjects;
  }

  /**
   * Retrieves the usable data objects that this access control gives access to, either directly, through inheritance from downstream grants, or by inheriting from a granted parent data object. Reflects the live graph, so it can differ briefly from the Insights access metric, which is calculated periodically.
   */
  public UsableAccessItemConnectionResult getUsableDataObjects() {
    return usableDataObjects;
  }

  public void setUsableDataObjects(UsableAccessItemConnectionResult usableDataObjects) {
    this.usableDataObjects = usableDataObjects;
  }

  /**
   * Retrieves the number of usable data objects that this access control gives access to.
   */
  public Count getNumberOfUsableDataObjects() {
    return numberOfUsableDataObjects;
  }

  public void setNumberOfUsableDataObjects(Count numberOfUsableDataObjects) {
    this.numberOfUsableDataObjects = numberOfUsableDataObjects;
  }

  /**
   * Retrieves the number of access controls which are in the WHAT list of this access control.
   */
  public Count getNumberOfWhatAccessControls() {
    return numberOfWhatAccessControls;
  }

  public void setNumberOfWhatAccessControls(Count numberOfWhatAccessControls) {
    this.numberOfWhatAccessControls = numberOfWhatAccessControls;
  }

  /**
   * If true, it indicates that the what of this access control couldn't be parsed on import
   */
  public boolean getWhatUnknown() {
    return whatUnknown;
  }

  public void setWhatUnknown(boolean whatUnknown) {
    this.whatUnknown = whatUnknown;
  }

  /**
   * Retrieves the data sources that this access control will get deployed to.
   */
  public List<DataSource> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<DataSource> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * Retrieves synchronization information for each linked data source.
   */
  public List<SyncData> getSyncData() {
    return syncData;
  }

  public void setSyncData(List<SyncData> syncData) {
    this.syncData = syncData;
  }

  /**
   * Retrieves the aggregated sync status for this access control across all linked data sources.
   */
  public SyncStatus getSyncStatus() {
    return syncStatus;
  }

  public void setSyncStatus(SyncStatus syncStatus) {
    this.syncStatus = syncStatus;
  }

  /**
   * Aggregated ABAC recalculation status across the WHO and WHAT scopes. Returns NotApplicable for external access controls or access controls without ABAC rules.
   */
  public AbacCalculationStatus getAbacCalculationStatus() {
    return abacCalculationStatus;
  }

  public void setAbacCalculationStatus(AbacCalculationStatus abacCalculationStatus) {
    this.abacCalculationStatus = abacCalculationStatus;
  }

  /**
   * Retrieves the permissions this access control (grant) provides on a specific data object.
   */
  public AccessPermissionsResult getPermissionsOnDataObject() {
    return permissionsOnDataObject;
  }

  public void setPermissionsOnDataObject(AccessPermissionsResult permissionsOnDataObject) {
    this.permissionsOnDataObject = permissionsOnDataObject;
  }

  /**
   * Get the validity date for a specific data object in the WHAT items of this access control.. This only works for grants of category Direct Access.
   */
  public Instant getValidityForDataObject() {
    return validityForDataObject;
  }

  public void setValidityForDataObject(Instant validityForDataObject) {
    this.validityForDataObject = validityForDataObject;
  }

  /**
   * Retrieves the validity date for a specific user in the WHO items of this access control.
   */
  public Instant getValidityForUser() {
    return validityForUser;
  }

  public void setValidityForUser(Instant validityForUser) {
    this.validityForUser = validityForUser;
  }

  /**
   * Retrieves the validity date for a specific access control in the WHO items of this access control.
   */
  public Instant getValidityForAccessControl() {
    return validityForAccessControl;
  }

  public void setValidityForAccessControl(Instant validityForAccessControl) {
    this.validityForAccessControl = validityForAccessControl;
  }

  public NextHopToUserResult getNextHopToUser() {
    return nextHopToUser;
  }

  public void setNextHopToUser(NextHopToUserResult nextHopToUser) {
    this.nextHopToUser = nextHopToUser;
  }

  public NextHopToDataObjectResult getNextHopToDataObject() {
    return nextHopToDataObject;
  }

  public void setNextHopToDataObject(NextHopToDataObjectResult nextHopToDataObject) {
    this.nextHopToDataObject = nextHopToDataObject;
  }

  public AccessControlMaskDetailConnectionResult getMaskDetails() {
    return maskDetails;
  }

  public void setMaskDetails(AccessControlMaskDetailConnectionResult maskDetails) {
    this.maskDetails = maskDetails;
  }

  public AccessControlFilterDetailConnectionResult getFilterDetails() {
    return filterDetails;
  }

  public void setFilterDetails(AccessControlFilterDetailConnectionResult filterDetails) {
    this.filterDetails = filterDetails;
  }

  /**
   * Same as `filterDetails` but grouped by filter: one entry per applicable filter, each exposing the filter, its applicable filter rules and a paginated list of the tables it applies to.
   */
  public AccessControlFilterGroupConnectionResult getGroupedFilterDetails() {
    return groupedFilterDetails;
  }

  public void setGroupedFilterDetails(
      AccessControlFilterGroupConnectionResult groupedFilterDetails) {
    this.groupedFilterDetails = groupedFilterDetails;
  }

  public Boolean getHasFilterOverride() {
    return hasFilterOverride;
  }

  public void setHasFilterOverride(Boolean hasFilterOverride) {
    this.hasFilterOverride = hasFilterOverride;
  }

  /**
   * Retrieves the access controls whose WHAT data objects overlap (equal or sit below) the WHAT data objects of this access control. WHO-agnostic: it lists the access controls that could apply to the items of this access control, independent of any beneficiary. Typically used to surface the masks, filters or shares available for the items of a grant. Access controls already part of this AC's own WHAT are excluded.
   */
  public AccessControlConnectionResult getOverlappingAccessControls() {
    return overlappingAccessControls;
  }

  public void setOverlappingAccessControls(
      AccessControlConnectionResult overlappingAccessControls) {
    this.overlappingAccessControls = overlappingAccessControls;
  }

  public RoleAssignmentConnectionResult getRoleAssignments() {
    return roleAssignments;
  }

  public void setRoleAssignments(RoleAssignmentConnectionResult roleAssignments) {
    this.roleAssignments = roleAssignments;
  }

  /**
   * Retrieves the owners of this access control. By default (if `filter` is not set), only manually-assigned (deletable) owners are returned; pass `filter: { sources: [Manual, DerivedFromCollibra, DerivedOther] }` to also include owners derived from a source system's configuration.
   */
  public List<RoleAssignmentTo> getOwners() {
    return owners;
  }

  public void setOwners(List<RoleAssignmentTo> owners) {
    this.owners = owners;
  }

  /**
   * Retrieves the owners of this access control, each paired with the source(s) it was assigned from.
   */
  public RoleOwnerAssignmentConnectionResult getOwnerAssignments() {
    return ownerAssignments;
  }

  public void setOwnerAssignments(RoleOwnerAssignmentConnectionResult ownerAssignments) {
    this.ownerAssignments = ownerAssignments;
  }

  public AccessGraphResult getAccessGraphToUser() {
    return accessGraphToUser;
  }

  public void setAccessGraphToUser(AccessGraphResult accessGraphToUser) {
    this.accessGraphToUser = accessGraphToUser;
  }

  public AccessGraphResult getAccessGraphToAccessControl() {
    return accessGraphToAccessControl;
  }

  public void setAccessGraphToAccessControl(AccessGraphResult accessGraphToAccessControl) {
    this.accessGraphToAccessControl = accessGraphToAccessControl;
  }

  public DataUsageConnectionResult getUsageInsightsByWhoItem() {
    return usageInsightsByWhoItem;
  }

  public void setUsageInsightsByWhoItem(DataUsageConnectionResult usageInsightsByWhoItem) {
    this.usageInsightsByWhoItem = usageInsightsByWhoItem;
  }

  /**
   * The insights of this access control on earlier days. Up to 90 points, so request it for the rows on screen.
   */
  public AccessControlInsightsHistoryResult getInsightsHistory() {
    return insightsHistory;
  }

  public void setInsightsHistory(AccessControlInsightsHistoryResult insightsHistory) {
    this.insightsHistory = insightsHistory;
  }

  /**
   * Retrieves the audit log entries for this access control.
   */
  public AuditDiffLogConnectionResult getAudit() {
    return audit;
  }

  public void setAudit(AuditDiffLogConnectionResult audit) {
    this.audit = audit;
  }

  public WhatSimulationResultOverview getSimulateWhatAbacRuleSummary() {
    return simulateWhatAbacRuleSummary;
  }

  public void setSimulateWhatAbacRuleSummary(
      WhatSimulationResultOverview simulateWhatAbacRuleSummary) {
    this.simulateWhatAbacRuleSummary = simulateWhatAbacRuleSummary;
  }

  public WhoSimulationResultOverview getSimulateWhoAbacRuleSummary() {
    return simulateWhoAbacRuleSummary;
  }

  public void setSimulateWhoAbacRuleSummary(
      WhoSimulationResultOverview simulateWhoAbacRuleSummary) {
    this.simulateWhoAbacRuleSummary = simulateWhoAbacRuleSummary;
  }

  /**
   * Retrieves the tags linked to this access control.
   */
  public TagConnectionResult getTags() {
    return tags;
  }

  public void setTags(TagConnectionResult tags) {
    this.tags = tags;
  }

  public DataObjectResult getCommonWhatDataObject() {
    return commonWhatDataObject;
  }

  public void setCommonWhatDataObject(DataObjectResult commonWhatDataObject) {
    this.commonWhatDataObject = commonWhatDataObject;
  }

  /**
   * Columns present on every WHAT data object of a filter, matched by name, sorted by name.
   * ABAC-resolved data objects are included once their scope has settled to UpToDate; while
   * Recalculating or Failed, only the statically-picked ones count. Empty for non-filter access
   * controls or when there is nothing to intersect — clients should fall back to free-text column
   * entry.
   */
  public CommonWhatColumnConnectionResult getCommonWhatColumns() {
    return commonWhatColumns;
  }

  public void setCommonWhatColumns(CommonWhatColumnConnectionResult commonWhatColumns) {
    this.commonWhatColumns = commonWhatColumns;
  }

  @Override
  public String toString() {
    return "AccessControl{id='" + id + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', category='" + category + "', currentPermissions='" + currentPermissions + "', name='" + name + "', namingHint='" + namingHint + "', state='" + state + "', action='" + action + "', description='" + description + "', source='" + source + "', roleAssetLink='" + roleAssetLink + "', whoAbacRules='" + whoAbacRules + "', whatAbacRules='" + whatAbacRules + "', whatAbacScope='" + whatAbacScope + "', policyRule='" + policyRule + "', external='" + external + "', notInternalizable='" + notInternalizable + "', volatile='" + _volatile + "', locks='" + locks + "', complete='" + complete + "', filterCriteria='" + filterCriteria + "', pendingUpdates='" + pendingUpdates + "', entityPartOfWho='" + entityPartOfWho + "', entityPartOfWhoDetails='" + entityPartOfWhoDetails + "', availablePromise='" + availablePromise + "', availablePromises='" + availablePromises + "', who='" + who + "', numberOfWho='" + numberOfWho + "', whoDataSourcesAndShares='" + whoDataSourcesAndShares + "', whoList='" + whoList + "', whoUsers='" + whoUsers + "', whoUnpackedUsers='" + whoUnpackedUsers + "', whoAccessControls='" + whoAccessControls + "', whoRecipients='" + whoRecipients + "', numberOfWhoUsers='" + numberOfWhoUsers + "', numberOfWhoUnpackedUsers='" + numberOfWhoUnpackedUsers + "', numberOfWhoAccessControls='" + numberOfWhoAccessControls + "', numberOfWhoDataSources='" + numberOfWhoDataSources + "', numberOfWhoRecipients='" + numberOfWhoRecipients + "', numberOfWhoItems='" + numberOfWhoItems + "', whoUnknown='" + whoUnknown + "', whatDataObjects='" + whatDataObjects + "', whatUnpackedDataObjects='" + whatUnpackedDataObjects + "', whatAccessControls='" + whatAccessControls + "', numberOfDataObjects='" + numberOfDataObjects + "', numberOfUnpackedDataObjects='" + numberOfUnpackedDataObjects + "', usableDataObjects='" + usableDataObjects + "', numberOfUsableDataObjects='" + numberOfUsableDataObjects + "', numberOfWhatAccessControls='" + numberOfWhatAccessControls + "', whatUnknown='" + whatUnknown + "', dataSources='" + dataSources + "', syncData='" + syncData + "', syncStatus='" + syncStatus + "', abacCalculationStatus='" + abacCalculationStatus + "', permissionsOnDataObject='" + permissionsOnDataObject + "', validityForDataObject='" + validityForDataObject + "', validityForUser='" + validityForUser + "', validityForAccessControl='" + validityForAccessControl + "', nextHopToUser='" + nextHopToUser + "', nextHopToDataObject='" + nextHopToDataObject + "', maskDetails='" + maskDetails + "', filterDetails='" + filterDetails + "', groupedFilterDetails='" + groupedFilterDetails + "', hasFilterOverride='" + hasFilterOverride + "', overlappingAccessControls='" + overlappingAccessControls + "', roleAssignments='" + roleAssignments + "', owners='" + owners + "', ownerAssignments='" + ownerAssignments + "', accessGraphToUser='" + accessGraphToUser + "', accessGraphToAccessControl='" + accessGraphToAccessControl + "', usageInsightsByWhoItem='" + usageInsightsByWhoItem + "', insightsHistory='" + insightsHistory + "', audit='" + audit + "', simulateWhatAbacRuleSummary='" + simulateWhatAbacRuleSummary + "', simulateWhoAbacRuleSummary='" + simulateWhoAbacRuleSummary + "', tags='" + tags + "', commonWhatDataObject='" + commonWhatDataObject + "', commonWhatColumns='" + commonWhatColumns + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControl that = (AccessControl) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(category, that.category) &&
        Objects.equals(currentPermissions, that.currentPermissions) &&
        Objects.equals(name, that.name) &&
        Objects.equals(namingHint, that.namingHint) &&
        Objects.equals(state, that.state) &&
        Objects.equals(action, that.action) &&
        Objects.equals(description, that.description) &&
        Objects.equals(source, that.source) &&
        Objects.equals(roleAssetLink, that.roleAssetLink) &&
        Objects.equals(whoAbacRules, that.whoAbacRules) &&
        Objects.equals(whatAbacRules, that.whatAbacRules) &&
        Objects.equals(whatAbacScope, that.whatAbacScope) &&
        Objects.equals(policyRule, that.policyRule) &&
        external == that.external &&
        notInternalizable == that.notInternalizable &&
        Objects.equals(_volatile, that._volatile) &&
        Objects.equals(locks, that.locks) &&
        Objects.equals(complete, that.complete) &&
        Objects.equals(filterCriteria, that.filterCriteria) &&
        pendingUpdates == that.pendingUpdates &&
        Objects.equals(entityPartOfWho, that.entityPartOfWho) &&
        Objects.equals(entityPartOfWhoDetails, that.entityPartOfWhoDetails) &&
        Objects.equals(availablePromise, that.availablePromise) &&
        Objects.equals(availablePromises, that.availablePromises) &&
        Objects.equals(who, that.who) &&
        Objects.equals(numberOfWho, that.numberOfWho) &&
        Objects.equals(whoDataSourcesAndShares, that.whoDataSourcesAndShares) &&
        Objects.equals(whoList, that.whoList) &&
        Objects.equals(whoUsers, that.whoUsers) &&
        Objects.equals(whoUnpackedUsers, that.whoUnpackedUsers) &&
        Objects.equals(whoAccessControls, that.whoAccessControls) &&
        Objects.equals(whoRecipients, that.whoRecipients) &&
        Objects.equals(numberOfWhoUsers, that.numberOfWhoUsers) &&
        Objects.equals(numberOfWhoUnpackedUsers, that.numberOfWhoUnpackedUsers) &&
        Objects.equals(numberOfWhoAccessControls, that.numberOfWhoAccessControls) &&
        Objects.equals(numberOfWhoDataSources, that.numberOfWhoDataSources) &&
        Objects.equals(numberOfWhoRecipients, that.numberOfWhoRecipients) &&
        Objects.equals(numberOfWhoItems, that.numberOfWhoItems) &&
        whoUnknown == that.whoUnknown &&
        Objects.equals(whatDataObjects, that.whatDataObjects) &&
        Objects.equals(whatUnpackedDataObjects, that.whatUnpackedDataObjects) &&
        Objects.equals(whatAccessControls, that.whatAccessControls) &&
        Objects.equals(numberOfDataObjects, that.numberOfDataObjects) &&
        Objects.equals(numberOfUnpackedDataObjects, that.numberOfUnpackedDataObjects) &&
        Objects.equals(usableDataObjects, that.usableDataObjects) &&
        Objects.equals(numberOfUsableDataObjects, that.numberOfUsableDataObjects) &&
        Objects.equals(numberOfWhatAccessControls, that.numberOfWhatAccessControls) &&
        whatUnknown == that.whatUnknown &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(syncData, that.syncData) &&
        Objects.equals(syncStatus, that.syncStatus) &&
        Objects.equals(abacCalculationStatus, that.abacCalculationStatus) &&
        Objects.equals(permissionsOnDataObject, that.permissionsOnDataObject) &&
        Objects.equals(validityForDataObject, that.validityForDataObject) &&
        Objects.equals(validityForUser, that.validityForUser) &&
        Objects.equals(validityForAccessControl, that.validityForAccessControl) &&
        Objects.equals(nextHopToUser, that.nextHopToUser) &&
        Objects.equals(nextHopToDataObject, that.nextHopToDataObject) &&
        Objects.equals(maskDetails, that.maskDetails) &&
        Objects.equals(filterDetails, that.filterDetails) &&
        Objects.equals(groupedFilterDetails, that.groupedFilterDetails) &&
        Objects.equals(hasFilterOverride, that.hasFilterOverride) &&
        Objects.equals(overlappingAccessControls, that.overlappingAccessControls) &&
        Objects.equals(roleAssignments, that.roleAssignments) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(ownerAssignments, that.ownerAssignments) &&
        Objects.equals(accessGraphToUser, that.accessGraphToUser) &&
        Objects.equals(accessGraphToAccessControl, that.accessGraphToAccessControl) &&
        Objects.equals(usageInsightsByWhoItem, that.usageInsightsByWhoItem) &&
        Objects.equals(insightsHistory, that.insightsHistory) &&
        Objects.equals(audit, that.audit) &&
        Objects.equals(simulateWhatAbacRuleSummary, that.simulateWhatAbacRuleSummary) &&
        Objects.equals(simulateWhoAbacRuleSummary, that.simulateWhoAbacRuleSummary) &&
        Objects.equals(tags, that.tags) &&
        Objects.equals(commonWhatDataObject, that.commonWhatDataObject) &&
        Objects.equals(commonWhatColumns, that.commonWhatColumns);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, createdAt, modifiedAt, category, currentPermissions, name, namingHint, state, action, description, source, roleAssetLink, whoAbacRules, whatAbacRules, whatAbacScope, policyRule, external, notInternalizable, _volatile, locks, complete, filterCriteria, pendingUpdates, entityPartOfWho, entityPartOfWhoDetails, availablePromise, availablePromises, who, numberOfWho, whoDataSourcesAndShares, whoList, whoUsers, whoUnpackedUsers, whoAccessControls, whoRecipients, numberOfWhoUsers, numberOfWhoUnpackedUsers, numberOfWhoAccessControls, numberOfWhoDataSources, numberOfWhoRecipients, numberOfWhoItems, whoUnknown, whatDataObjects, whatUnpackedDataObjects, whatAccessControls, numberOfDataObjects, numberOfUnpackedDataObjects, usableDataObjects, numberOfUsableDataObjects, numberOfWhatAccessControls, whatUnknown, dataSources, syncData, syncStatus, abacCalculationStatus, permissionsOnDataObject, validityForDataObject, validityForUser, validityForAccessControl, nextHopToUser, nextHopToDataObject, maskDetails, filterDetails, groupedFilterDetails, hasFilterOverride, overlappingAccessControls, roleAssignments, owners, ownerAssignments, accessGraphToUser, accessGraphToAccessControl, usageInsightsByWhoItem, insightsHistory, audit, simulateWhatAbacRuleSummary, simulateWhoAbacRuleSummary, tags, commonWhatDataObject, commonWhatColumns);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Unique identifier of the access control.
     */
    private String id;

    /**
     * Timestamp when the access control was created.
     */
    private Instant createdAt;

    /**
     * Timestamp when the access control was last modified.
     */
    private Instant modifiedAt;

    /**
     * In case the access control is a grant (action), this contains the grant category (determining the behavior of the grant).
     */
    private GrantCategory category;

    private List<ApplicationPermission> currentPermissions;

    /**
     * Name of the access control.
     */
    private String name;

    /**
     * Naming hint for the access control, used for generating the actual names in target systems.
     */
    private String namingHint;

    /**
     * State of the access control.
     */
    private AccessControlState state;

    /**
     * Action of the access control to determine if it is a grant, mask, filter or group.
     */
    private AccessControlAction action;

    /**
     * Detailed description of the access control.
     */
    private String description;

    /**
     * Source defines the source of the access control, if managed by third party tool.
     */
    private String source;

    /**
     * The linked Collibra asset (e.g. Data Product Port, Data Set) associated with this access control.
     */
    private RoleAssetLink roleAssetLink;

    /**
     * The list of ABAC rules for calculating the WHO items dynamically.
     */
    private List<WhoAbacRule> whoAbacRules;

    /**
     * The list of ABAC rules for calculating the WHAT items dynamically.
     */
    private List<WhatAbacRule> whatAbacRules;

    /**
     * Retrieves the scope Data Objects for a specific WHAT ABAC rule.
     */
    private DataObjectConnectionResult whatAbacScope;

    /**
     * The policy rule as a string. This is used only for certain cases, like imported row-level filters and column masks or for row-level filters that are implemented like this.
     */
    private String policyRule;

    /**
     * Indicates whether the access control is managed externally (in the Data Source) or internally (in the Collibra Data Access application).
     */
    private boolean external;

    /**
     * For externally managed access controls, indicates whether the access control cannot be internalized.
     */
    private boolean notInternalizable;

    /**
     * When true, the access control is eligible for automatic soft-deletion once its last static WHO-link is removed. Cannot be set on Mask or Filter actions.
     */
    private Boolean _volatile;

    /**
     * The list of locks that are configured on this access control. Locks can be used to prevent editing certain parts of the access control, typically because they are managed outside of Collibra Data Access and so should be imported from instead of exported to the data source). 
     */
    private List<AccessControlLockData> locks;

    /**
     * Indicates if this external access control is complete, meaning that all linked entities are knows in Collibra Data Access. If an imported access control is incomplete, information will be lost when internalizing the access control, because only the known entities will be kept.
     */
    private Boolean complete;

    /**
     * For access controls with `action=Filter`, this contains the boolean expression determining the filter criteria.
     */
    private DataComparisonExpression filterCriteria;

    /**
     * For large updates to the access control, some changes may be handled asynchronously in the background. This field indicates the number of pending updates still being processed.
     */
    private int pendingUpdates;

    /**
     * Returns true is the given entity is part of the WHO items of this access control (excluding promises). If entityId is not set, the current user will be used.
     */
    private Boolean entityPartOfWho;

    /**
     * Returns details about the given entity being part of the WHO items of this access control (excluding promises). If entityId is not set, the current user will be used.
     */
    private AccessWhoItem entityPartOfWhoDetails;

    /**
     * Returns true if there is an available promise for the given entity on this access control. If entityId is not set, the current user will be used.
     */
    private PromiseDetailsResult availablePromise;

    /**
     * Lists the access controls that this access control (group) can request access to.
     */
    private PromiseDetailsConnectionResult availablePromises;

    /**
     * Retrieves the WHO items for this access control. When `unpack` is set to true, this will return all the users that are part of the WHO items, including those coming through inheritance (of grants or groups). When unpacking, deleted/inactive access controls in the inheritance chain never propagate access and are always skipped. By default, access controls whose type is not Grant, GrantVariation or Group (i.e. Mask, Filter, FilterRule) are also skipped.
     */
    private AccessWhoItemConnectionResult who;

    /**
     * Retrieves the number of WHO items for this access control. When `unpack` is set to true, this will return the number of (unique) users that are part of the WHO items, including those coming through inheritance of upstream grants and groups). When unpacking, deleted/inactive access controls in the inheritance chain never propagate access and are always skipped. By default, access controls whose type is not Grant, GrantVariation or Group (i.e. Mask, Filter, FilterRule) are also skipped.
     */
    private Count numberOfWho;

    private DataSourceShareConnectionResult whoDataSourcesAndShares;

    private AccessWhoItemConnectionResult whoList;

    private AccessWhoItemConnectionResult whoUsers;

    private AccessWhoItemConnectionResult whoUnpackedUsers;

    private AccessWhoItemConnectionResult whoAccessControls;

    private AccessWhoItemConnectionResult whoRecipients;

    private Count numberOfWhoUsers;

    private Count numberOfWhoUnpackedUsers;

    private Count numberOfWhoAccessControls;

    private Count numberOfWhoDataSources;

    private Count numberOfWhoRecipients;

    private Count numberOfWhoItems;

    /**
     * If true, it indicates that the who of this access control couldn't be parsed on import
     */
    private boolean whoUnknown;

    /**
     * Retrieves the WHAT data objects which are directly linked to this access control.
     */
    private AccessWhatDataObjectItemConnectionResult whatDataObjects;

    /**
     * Retrieves the WHAT data objects which are linked to this access control either directly or through inheritance from downstream grants.
     */
    private AccessWhatDataObjectItemConnectionResult whatUnpackedDataObjects;

    /**
     * Retrieves the access controls which are in the WHAT list of this access control. This basically means that this access control is in the WHO list of those access controls.
     */
    private AccessWhatAccessControlItemConnectionResult whatAccessControls;

    /**
     * Retrieves the number of WHAT data objects which are directly linked to this access control. Data Objects related through ABAC rules are excluded.
     */
    private Count numberOfDataObjects;

    /**
     * Retrieves the number of WHAT data objects which are linked to this access control either directly or through inheritance from downstream grants. Data Objects related through ABAC rules are included.
     */
    private Count numberOfUnpackedDataObjects;

    /**
     * Retrieves the usable data objects that this access control gives access to, either directly, through inheritance from downstream grants, or by inheriting from a granted parent data object. Reflects the live graph, so it can differ briefly from the Insights access metric, which is calculated periodically.
     */
    private UsableAccessItemConnectionResult usableDataObjects;

    /**
     * Retrieves the number of usable data objects that this access control gives access to.
     */
    private Count numberOfUsableDataObjects;

    /**
     * Retrieves the number of access controls which are in the WHAT list of this access control.
     */
    private Count numberOfWhatAccessControls;

    /**
     * If true, it indicates that the what of this access control couldn't be parsed on import
     */
    private boolean whatUnknown;

    /**
     * Retrieves the data sources that this access control will get deployed to.
     */
    private List<DataSource> dataSources;

    /**
     * Retrieves synchronization information for each linked data source.
     */
    private List<SyncData> syncData;

    /**
     * Retrieves the aggregated sync status for this access control across all linked data sources.
     */
    private SyncStatus syncStatus;

    /**
     * Aggregated ABAC recalculation status across the WHO and WHAT scopes. Returns NotApplicable for external access controls or access controls without ABAC rules.
     */
    private AbacCalculationStatus abacCalculationStatus;

    /**
     * Retrieves the permissions this access control (grant) provides on a specific data object.
     */
    private AccessPermissionsResult permissionsOnDataObject;

    /**
     * Get the validity date for a specific data object in the WHAT items of this access control.. This only works for grants of category Direct Access.
     */
    private Instant validityForDataObject;

    /**
     * Retrieves the validity date for a specific user in the WHO items of this access control.
     */
    private Instant validityForUser;

    /**
     * Retrieves the validity date for a specific access control in the WHO items of this access control.
     */
    private Instant validityForAccessControl;

    private NextHopToUserResult nextHopToUser;

    private NextHopToDataObjectResult nextHopToDataObject;

    private AccessControlMaskDetailConnectionResult maskDetails;

    private AccessControlFilterDetailConnectionResult filterDetails;

    /**
     * Same as `filterDetails` but grouped by filter: one entry per applicable filter, each exposing the filter, its applicable filter rules and a paginated list of the tables it applies to.
     */
    private AccessControlFilterGroupConnectionResult groupedFilterDetails;

    private Boolean hasFilterOverride;

    /**
     * Retrieves the access controls whose WHAT data objects overlap (equal or sit below) the WHAT data objects of this access control. WHO-agnostic: it lists the access controls that could apply to the items of this access control, independent of any beneficiary. Typically used to surface the masks, filters or shares available for the items of a grant. Access controls already part of this AC's own WHAT are excluded.
     */
    private AccessControlConnectionResult overlappingAccessControls;

    private RoleAssignmentConnectionResult roleAssignments;

    /**
     * Retrieves the owners of this access control. By default (if `filter` is not set), only manually-assigned (deletable) owners are returned; pass `filter: { sources: [Manual, DerivedFromCollibra, DerivedOther] }` to also include owners derived from a source system's configuration.
     */
    private List<RoleAssignmentTo> owners;

    /**
     * Retrieves the owners of this access control, each paired with the source(s) it was assigned from.
     */
    private RoleOwnerAssignmentConnectionResult ownerAssignments;

    private AccessGraphResult accessGraphToUser;

    private AccessGraphResult accessGraphToAccessControl;

    private DataUsageConnectionResult usageInsightsByWhoItem;

    /**
     * The insights of this access control on earlier days. Up to 90 points, so request it for the rows on screen.
     */
    private AccessControlInsightsHistoryResult insightsHistory;

    /**
     * Retrieves the audit log entries for this access control.
     */
    private AuditDiffLogConnectionResult audit;

    private WhatSimulationResultOverview simulateWhatAbacRuleSummary;

    private WhoSimulationResultOverview simulateWhoAbacRuleSummary;

    /**
     * Retrieves the tags linked to this access control.
     */
    private TagConnectionResult tags;

    private DataObjectResult commonWhatDataObject;

    /**
     * Columns present on every WHAT data object of a filter, matched by name, sorted by name.
     * ABAC-resolved data objects are included once their scope has settled to UpToDate; while
     * Recalculating or Failed, only the statically-picked ones count. Empty for non-filter access
     * controls or when there is nothing to intersect — clients should fall back to free-text column
     * entry.
     */
    private CommonWhatColumnConnectionResult commonWhatColumns;

    public AccessControl build() {
      AccessControl result = new AccessControl();
      result.id = this.id;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.category = this.category;
      result.currentPermissions = this.currentPermissions;
      result.name = this.name;
      result.namingHint = this.namingHint;
      result.state = this.state;
      result.action = this.action;
      result.description = this.description;
      result.source = this.source;
      result.roleAssetLink = this.roleAssetLink;
      result.whoAbacRules = this.whoAbacRules;
      result.whatAbacRules = this.whatAbacRules;
      result.whatAbacScope = this.whatAbacScope;
      result.policyRule = this.policyRule;
      result.external = this.external;
      result.notInternalizable = this.notInternalizable;
      result._volatile = this._volatile;
      result.locks = this.locks;
      result.complete = this.complete;
      result.filterCriteria = this.filterCriteria;
      result.pendingUpdates = this.pendingUpdates;
      result.entityPartOfWho = this.entityPartOfWho;
      result.entityPartOfWhoDetails = this.entityPartOfWhoDetails;
      result.availablePromise = this.availablePromise;
      result.availablePromises = this.availablePromises;
      result.who = this.who;
      result.numberOfWho = this.numberOfWho;
      result.whoDataSourcesAndShares = this.whoDataSourcesAndShares;
      result.whoList = this.whoList;
      result.whoUsers = this.whoUsers;
      result.whoUnpackedUsers = this.whoUnpackedUsers;
      result.whoAccessControls = this.whoAccessControls;
      result.whoRecipients = this.whoRecipients;
      result.numberOfWhoUsers = this.numberOfWhoUsers;
      result.numberOfWhoUnpackedUsers = this.numberOfWhoUnpackedUsers;
      result.numberOfWhoAccessControls = this.numberOfWhoAccessControls;
      result.numberOfWhoDataSources = this.numberOfWhoDataSources;
      result.numberOfWhoRecipients = this.numberOfWhoRecipients;
      result.numberOfWhoItems = this.numberOfWhoItems;
      result.whoUnknown = this.whoUnknown;
      result.whatDataObjects = this.whatDataObjects;
      result.whatUnpackedDataObjects = this.whatUnpackedDataObjects;
      result.whatAccessControls = this.whatAccessControls;
      result.numberOfDataObjects = this.numberOfDataObjects;
      result.numberOfUnpackedDataObjects = this.numberOfUnpackedDataObjects;
      result.usableDataObjects = this.usableDataObjects;
      result.numberOfUsableDataObjects = this.numberOfUsableDataObjects;
      result.numberOfWhatAccessControls = this.numberOfWhatAccessControls;
      result.whatUnknown = this.whatUnknown;
      result.dataSources = this.dataSources;
      result.syncData = this.syncData;
      result.syncStatus = this.syncStatus;
      result.abacCalculationStatus = this.abacCalculationStatus;
      result.permissionsOnDataObject = this.permissionsOnDataObject;
      result.validityForDataObject = this.validityForDataObject;
      result.validityForUser = this.validityForUser;
      result.validityForAccessControl = this.validityForAccessControl;
      result.nextHopToUser = this.nextHopToUser;
      result.nextHopToDataObject = this.nextHopToDataObject;
      result.maskDetails = this.maskDetails;
      result.filterDetails = this.filterDetails;
      result.groupedFilterDetails = this.groupedFilterDetails;
      result.hasFilterOverride = this.hasFilterOverride;
      result.overlappingAccessControls = this.overlappingAccessControls;
      result.roleAssignments = this.roleAssignments;
      result.owners = this.owners;
      result.ownerAssignments = this.ownerAssignments;
      result.accessGraphToUser = this.accessGraphToUser;
      result.accessGraphToAccessControl = this.accessGraphToAccessControl;
      result.usageInsightsByWhoItem = this.usageInsightsByWhoItem;
      result.insightsHistory = this.insightsHistory;
      result.audit = this.audit;
      result.simulateWhatAbacRuleSummary = this.simulateWhatAbacRuleSummary;
      result.simulateWhoAbacRuleSummary = this.simulateWhoAbacRuleSummary;
      result.tags = this.tags;
      result.commonWhatDataObject = this.commonWhatDataObject;
      result.commonWhatColumns = this.commonWhatColumns;
      return result;
    }

    /**
     * Unique identifier of the access control.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Timestamp when the access control was created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * Timestamp when the access control was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    /**
     * In case the access control is a grant (action), this contains the grant category (determining the behavior of the grant).
     */
    public Builder category(GrantCategory category) {
      this.category = category;
      return this;
    }

    public Builder currentPermissions(List<ApplicationPermission> currentPermissions) {
      this.currentPermissions = currentPermissions;
      return this;
    }

    /**
     * Name of the access control.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * Naming hint for the access control, used for generating the actual names in target systems.
     */
    public Builder namingHint(String namingHint) {
      this.namingHint = namingHint;
      return this;
    }

    /**
     * State of the access control.
     */
    public Builder state(AccessControlState state) {
      this.state = state;
      return this;
    }

    /**
     * Action of the access control to determine if it is a grant, mask, filter or group.
     */
    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    /**
     * Detailed description of the access control.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * Source defines the source of the access control, if managed by third party tool.
     */
    public Builder source(String source) {
      this.source = source;
      return this;
    }

    /**
     * The linked Collibra asset (e.g. Data Product Port, Data Set) associated with this access control.
     */
    public Builder roleAssetLink(RoleAssetLink roleAssetLink) {
      this.roleAssetLink = roleAssetLink;
      return this;
    }

    /**
     * The list of ABAC rules for calculating the WHO items dynamically.
     */
    public Builder whoAbacRules(List<WhoAbacRule> whoAbacRules) {
      this.whoAbacRules = whoAbacRules;
      return this;
    }

    /**
     * The list of ABAC rules for calculating the WHAT items dynamically.
     */
    public Builder whatAbacRules(List<WhatAbacRule> whatAbacRules) {
      this.whatAbacRules = whatAbacRules;
      return this;
    }

    /**
     * Retrieves the scope Data Objects for a specific WHAT ABAC rule.
     */
    public Builder whatAbacScope(DataObjectConnectionResult whatAbacScope) {
      this.whatAbacScope = whatAbacScope;
      return this;
    }

    /**
     * The policy rule as a string. This is used only for certain cases, like imported row-level filters and column masks or for row-level filters that are implemented like this.
     */
    public Builder policyRule(String policyRule) {
      this.policyRule = policyRule;
      return this;
    }

    /**
     * Indicates whether the access control is managed externally (in the Data Source) or internally (in the Collibra Data Access application).
     */
    public Builder external(boolean external) {
      this.external = external;
      return this;
    }

    /**
     * For externally managed access controls, indicates whether the access control cannot be internalized.
     */
    public Builder notInternalizable(boolean notInternalizable) {
      this.notInternalizable = notInternalizable;
      return this;
    }

    /**
     * When true, the access control is eligible for automatic soft-deletion once its last static WHO-link is removed. Cannot be set on Mask or Filter actions.
     */
    public Builder _volatile(Boolean _volatile) {
      this._volatile = _volatile;
      return this;
    }

    /**
     * The list of locks that are configured on this access control. Locks can be used to prevent editing certain parts of the access control, typically because they are managed outside of Collibra Data Access and so should be imported from instead of exported to the data source). 
     */
    public Builder locks(List<AccessControlLockData> locks) {
      this.locks = locks;
      return this;
    }

    /**
     * Indicates if this external access control is complete, meaning that all linked entities are knows in Collibra Data Access. If an imported access control is incomplete, information will be lost when internalizing the access control, because only the known entities will be kept.
     */
    public Builder complete(Boolean complete) {
      this.complete = complete;
      return this;
    }

    /**
     * For access controls with `action=Filter`, this contains the boolean expression determining the filter criteria.
     */
    public Builder filterCriteria(DataComparisonExpression filterCriteria) {
      this.filterCriteria = filterCriteria;
      return this;
    }

    /**
     * For large updates to the access control, some changes may be handled asynchronously in the background. This field indicates the number of pending updates still being processed.
     */
    public Builder pendingUpdates(int pendingUpdates) {
      this.pendingUpdates = pendingUpdates;
      return this;
    }

    /**
     * Returns true is the given entity is part of the WHO items of this access control (excluding promises). If entityId is not set, the current user will be used.
     */
    public Builder entityPartOfWho(Boolean entityPartOfWho) {
      this.entityPartOfWho = entityPartOfWho;
      return this;
    }

    /**
     * Returns details about the given entity being part of the WHO items of this access control (excluding promises). If entityId is not set, the current user will be used.
     */
    public Builder entityPartOfWhoDetails(AccessWhoItem entityPartOfWhoDetails) {
      this.entityPartOfWhoDetails = entityPartOfWhoDetails;
      return this;
    }

    /**
     * Returns true if there is an available promise for the given entity on this access control. If entityId is not set, the current user will be used.
     */
    public Builder availablePromise(PromiseDetailsResult availablePromise) {
      this.availablePromise = availablePromise;
      return this;
    }

    /**
     * Lists the access controls that this access control (group) can request access to.
     */
    public Builder availablePromises(PromiseDetailsConnectionResult availablePromises) {
      this.availablePromises = availablePromises;
      return this;
    }

    /**
     * Retrieves the WHO items for this access control. When `unpack` is set to true, this will return all the users that are part of the WHO items, including those coming through inheritance (of grants or groups). When unpacking, deleted/inactive access controls in the inheritance chain never propagate access and are always skipped. By default, access controls whose type is not Grant, GrantVariation or Group (i.e. Mask, Filter, FilterRule) are also skipped.
     */
    public Builder who(AccessWhoItemConnectionResult who) {
      this.who = who;
      return this;
    }

    /**
     * Retrieves the number of WHO items for this access control. When `unpack` is set to true, this will return the number of (unique) users that are part of the WHO items, including those coming through inheritance of upstream grants and groups). When unpacking, deleted/inactive access controls in the inheritance chain never propagate access and are always skipped. By default, access controls whose type is not Grant, GrantVariation or Group (i.e. Mask, Filter, FilterRule) are also skipped.
     */
    public Builder numberOfWho(Count numberOfWho) {
      this.numberOfWho = numberOfWho;
      return this;
    }

    public Builder whoDataSourcesAndShares(
        DataSourceShareConnectionResult whoDataSourcesAndShares) {
      this.whoDataSourcesAndShares = whoDataSourcesAndShares;
      return this;
    }

    public Builder whoList(AccessWhoItemConnectionResult whoList) {
      this.whoList = whoList;
      return this;
    }

    public Builder whoUsers(AccessWhoItemConnectionResult whoUsers) {
      this.whoUsers = whoUsers;
      return this;
    }

    public Builder whoUnpackedUsers(AccessWhoItemConnectionResult whoUnpackedUsers) {
      this.whoUnpackedUsers = whoUnpackedUsers;
      return this;
    }

    public Builder whoAccessControls(AccessWhoItemConnectionResult whoAccessControls) {
      this.whoAccessControls = whoAccessControls;
      return this;
    }

    public Builder whoRecipients(AccessWhoItemConnectionResult whoRecipients) {
      this.whoRecipients = whoRecipients;
      return this;
    }

    public Builder numberOfWhoUsers(Count numberOfWhoUsers) {
      this.numberOfWhoUsers = numberOfWhoUsers;
      return this;
    }

    public Builder numberOfWhoUnpackedUsers(Count numberOfWhoUnpackedUsers) {
      this.numberOfWhoUnpackedUsers = numberOfWhoUnpackedUsers;
      return this;
    }

    public Builder numberOfWhoAccessControls(Count numberOfWhoAccessControls) {
      this.numberOfWhoAccessControls = numberOfWhoAccessControls;
      return this;
    }

    public Builder numberOfWhoDataSources(Count numberOfWhoDataSources) {
      this.numberOfWhoDataSources = numberOfWhoDataSources;
      return this;
    }

    public Builder numberOfWhoRecipients(Count numberOfWhoRecipients) {
      this.numberOfWhoRecipients = numberOfWhoRecipients;
      return this;
    }

    public Builder numberOfWhoItems(Count numberOfWhoItems) {
      this.numberOfWhoItems = numberOfWhoItems;
      return this;
    }

    /**
     * If true, it indicates that the who of this access control couldn't be parsed on import
     */
    public Builder whoUnknown(boolean whoUnknown) {
      this.whoUnknown = whoUnknown;
      return this;
    }

    /**
     * Retrieves the WHAT data objects which are directly linked to this access control.
     */
    public Builder whatDataObjects(AccessWhatDataObjectItemConnectionResult whatDataObjects) {
      this.whatDataObjects = whatDataObjects;
      return this;
    }

    /**
     * Retrieves the WHAT data objects which are linked to this access control either directly or through inheritance from downstream grants.
     */
    public Builder whatUnpackedDataObjects(
        AccessWhatDataObjectItemConnectionResult whatUnpackedDataObjects) {
      this.whatUnpackedDataObjects = whatUnpackedDataObjects;
      return this;
    }

    /**
     * Retrieves the access controls which are in the WHAT list of this access control. This basically means that this access control is in the WHO list of those access controls.
     */
    public Builder whatAccessControls(
        AccessWhatAccessControlItemConnectionResult whatAccessControls) {
      this.whatAccessControls = whatAccessControls;
      return this;
    }

    /**
     * Retrieves the number of WHAT data objects which are directly linked to this access control. Data Objects related through ABAC rules are excluded.
     */
    public Builder numberOfDataObjects(Count numberOfDataObjects) {
      this.numberOfDataObjects = numberOfDataObjects;
      return this;
    }

    /**
     * Retrieves the number of WHAT data objects which are linked to this access control either directly or through inheritance from downstream grants. Data Objects related through ABAC rules are included.
     */
    public Builder numberOfUnpackedDataObjects(Count numberOfUnpackedDataObjects) {
      this.numberOfUnpackedDataObjects = numberOfUnpackedDataObjects;
      return this;
    }

    /**
     * Retrieves the usable data objects that this access control gives access to, either directly, through inheritance from downstream grants, or by inheriting from a granted parent data object. Reflects the live graph, so it can differ briefly from the Insights access metric, which is calculated periodically.
     */
    public Builder usableDataObjects(UsableAccessItemConnectionResult usableDataObjects) {
      this.usableDataObjects = usableDataObjects;
      return this;
    }

    /**
     * Retrieves the number of usable data objects that this access control gives access to.
     */
    public Builder numberOfUsableDataObjects(Count numberOfUsableDataObjects) {
      this.numberOfUsableDataObjects = numberOfUsableDataObjects;
      return this;
    }

    /**
     * Retrieves the number of access controls which are in the WHAT list of this access control.
     */
    public Builder numberOfWhatAccessControls(Count numberOfWhatAccessControls) {
      this.numberOfWhatAccessControls = numberOfWhatAccessControls;
      return this;
    }

    /**
     * If true, it indicates that the what of this access control couldn't be parsed on import
     */
    public Builder whatUnknown(boolean whatUnknown) {
      this.whatUnknown = whatUnknown;
      return this;
    }

    /**
     * Retrieves the data sources that this access control will get deployed to.
     */
    public Builder dataSources(List<DataSource> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * Retrieves synchronization information for each linked data source.
     */
    public Builder syncData(List<SyncData> syncData) {
      this.syncData = syncData;
      return this;
    }

    /**
     * Retrieves the aggregated sync status for this access control across all linked data sources.
     */
    public Builder syncStatus(SyncStatus syncStatus) {
      this.syncStatus = syncStatus;
      return this;
    }

    /**
     * Aggregated ABAC recalculation status across the WHO and WHAT scopes. Returns NotApplicable for external access controls or access controls without ABAC rules.
     */
    public Builder abacCalculationStatus(AbacCalculationStatus abacCalculationStatus) {
      this.abacCalculationStatus = abacCalculationStatus;
      return this;
    }

    /**
     * Retrieves the permissions this access control (grant) provides on a specific data object.
     */
    public Builder permissionsOnDataObject(AccessPermissionsResult permissionsOnDataObject) {
      this.permissionsOnDataObject = permissionsOnDataObject;
      return this;
    }

    /**
     * Get the validity date for a specific data object in the WHAT items of this access control.. This only works for grants of category Direct Access.
     */
    public Builder validityForDataObject(Instant validityForDataObject) {
      this.validityForDataObject = validityForDataObject;
      return this;
    }

    /**
     * Retrieves the validity date for a specific user in the WHO items of this access control.
     */
    public Builder validityForUser(Instant validityForUser) {
      this.validityForUser = validityForUser;
      return this;
    }

    /**
     * Retrieves the validity date for a specific access control in the WHO items of this access control.
     */
    public Builder validityForAccessControl(Instant validityForAccessControl) {
      this.validityForAccessControl = validityForAccessControl;
      return this;
    }

    public Builder nextHopToUser(NextHopToUserResult nextHopToUser) {
      this.nextHopToUser = nextHopToUser;
      return this;
    }

    public Builder nextHopToDataObject(NextHopToDataObjectResult nextHopToDataObject) {
      this.nextHopToDataObject = nextHopToDataObject;
      return this;
    }

    public Builder maskDetails(AccessControlMaskDetailConnectionResult maskDetails) {
      this.maskDetails = maskDetails;
      return this;
    }

    public Builder filterDetails(AccessControlFilterDetailConnectionResult filterDetails) {
      this.filterDetails = filterDetails;
      return this;
    }

    /**
     * Same as `filterDetails` but grouped by filter: one entry per applicable filter, each exposing the filter, its applicable filter rules and a paginated list of the tables it applies to.
     */
    public Builder groupedFilterDetails(
        AccessControlFilterGroupConnectionResult groupedFilterDetails) {
      this.groupedFilterDetails = groupedFilterDetails;
      return this;
    }

    public Builder hasFilterOverride(Boolean hasFilterOverride) {
      this.hasFilterOverride = hasFilterOverride;
      return this;
    }

    /**
     * Retrieves the access controls whose WHAT data objects overlap (equal or sit below) the WHAT data objects of this access control. WHO-agnostic: it lists the access controls that could apply to the items of this access control, independent of any beneficiary. Typically used to surface the masks, filters or shares available for the items of a grant. Access controls already part of this AC's own WHAT are excluded.
     */
    public Builder overlappingAccessControls(
        AccessControlConnectionResult overlappingAccessControls) {
      this.overlappingAccessControls = overlappingAccessControls;
      return this;
    }

    public Builder roleAssignments(RoleAssignmentConnectionResult roleAssignments) {
      this.roleAssignments = roleAssignments;
      return this;
    }

    /**
     * Retrieves the owners of this access control. By default (if `filter` is not set), only manually-assigned (deletable) owners are returned; pass `filter: { sources: [Manual, DerivedFromCollibra, DerivedOther] }` to also include owners derived from a source system's configuration.
     */
    public Builder owners(List<RoleAssignmentTo> owners) {
      this.owners = owners;
      return this;
    }

    /**
     * Retrieves the owners of this access control, each paired with the source(s) it was assigned from.
     */
    public Builder ownerAssignments(RoleOwnerAssignmentConnectionResult ownerAssignments) {
      this.ownerAssignments = ownerAssignments;
      return this;
    }

    public Builder accessGraphToUser(AccessGraphResult accessGraphToUser) {
      this.accessGraphToUser = accessGraphToUser;
      return this;
    }

    public Builder accessGraphToAccessControl(AccessGraphResult accessGraphToAccessControl) {
      this.accessGraphToAccessControl = accessGraphToAccessControl;
      return this;
    }

    public Builder usageInsightsByWhoItem(DataUsageConnectionResult usageInsightsByWhoItem) {
      this.usageInsightsByWhoItem = usageInsightsByWhoItem;
      return this;
    }

    /**
     * The insights of this access control on earlier days. Up to 90 points, so request it for the rows on screen.
     */
    public Builder insightsHistory(AccessControlInsightsHistoryResult insightsHistory) {
      this.insightsHistory = insightsHistory;
      return this;
    }

    /**
     * Retrieves the audit log entries for this access control.
     */
    public Builder audit(AuditDiffLogConnectionResult audit) {
      this.audit = audit;
      return this;
    }

    public Builder simulateWhatAbacRuleSummary(
        WhatSimulationResultOverview simulateWhatAbacRuleSummary) {
      this.simulateWhatAbacRuleSummary = simulateWhatAbacRuleSummary;
      return this;
    }

    public Builder simulateWhoAbacRuleSummary(
        WhoSimulationResultOverview simulateWhoAbacRuleSummary) {
      this.simulateWhoAbacRuleSummary = simulateWhoAbacRuleSummary;
      return this;
    }

    /**
     * Retrieves the tags linked to this access control.
     */
    public Builder tags(TagConnectionResult tags) {
      this.tags = tags;
      return this;
    }

    public Builder commonWhatDataObject(DataObjectResult commonWhatDataObject) {
      this.commonWhatDataObject = commonWhatDataObject;
      return this;
    }

    /**
     * Columns present on every WHAT data object of a filter, matched by name, sorted by name.
     * ABAC-resolved data objects are included once their scope has settled to UpToDate; while
     * Recalculating or Failed, only the statically-picked ones count. Empty for non-filter access
     * controls or when there is nothing to intersect — clients should fall back to free-text column
     * entry.
     */
    public Builder commonWhatColumns(CommonWhatColumnConnectionResult commonWhatColumns) {
      this.commonWhatColumns = commonWhatColumns;
      return this;
    }
  }
}
