package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Represents a data source in Collibra Data Access.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataSource implements AccessWhoItemItem,
    DataSourceResult,
    GraphItem,
    IssueEntity,
    RoleAssignmentOn,
    SearchItem {
  /**
   * The unique identifier of the data source.
   */
  private String id;

  /**
   * The display name of the data source.
   */
  private String name;

  /**
   * The description of the data source.
   */
  private String description;

  private List<ApplicationPermission> currentPermissions;

  /**
   * Indicates when the data source was initially created.
   */
  private Instant createdAt;

  /**
   * Indicates when the data source was last modified.
   */
  private Instant modifiedAt;

  /**
   * Indicates when access controls in this data source were last modified.
   */
  private Instant accessLastChanged;

  /**
   * If true, this data source supports column masking. This is set by the connector during a sync.
   */
  private boolean supportsColumnMasking;

  /**
   * If true, this data source supports row-level filtering. This is set by the connector during a sync.
   */
  private boolean supportsRowFiltering;

  private boolean supportsColumnFiltering;

  private boolean supportsDataSharing;

  /**
   * List of supported feature. This is set by the connector during a sync.
   */
  private List<DataSourceFeatures> supportedFeatures;

  /**
   * If true, this data source has an access control type that is not a named entity (an ACL system). This is set by the connector during a sync.
   */
  private boolean hasAcl;

  /**
   * The list of data object types that are available in this data source. This is set by the connector during a sync.
   */
  private List<DataObjectType> dataObjectTypes;

  /**
   * The list of access control types that are available in this data source. This is set by the connector during a sync.
   */
  private List<AccessControlType> accessControlTypes;

  /**
   * The access control type used to represent SCIM-provisioned groups in this data source. Must match the type of one of the [accessControlTypes]({{Types.AccessControlType}}). Null if not set.
   */
  private String scimAccessControlType;

  /**
   * The type identifier of this data source. This is set by the connector during a sync.
   */
  private String type;

  /**
   * If true, this data source is provisioned by the system (e.g. the Collibra system data source) and cannot be edited, synced, or deleted.
   */
  private boolean system;

  private String icon;

  private boolean canRequestAccess;

  private List<String> canRequestAccessToTypes;

  /**
   * Contains meta data about how column masking works in this data source.
   */
  private MaskingMetadata maskingMetadata;

  /**
   * Contains meta data about how row-level filtering works in this data source.
   */
  private FilterMetadata filterMetadata;

  private ShareMetadata shareMetadata;

  /**
   * List the tags that are set on this data source.
   */
  private TagConnectionResult tags;

  /**
   * List the data objects in this data source.
   */
  private DataObjectConnectionResult dataObjects;

  private DataObject childDataObject;

  /**
   * List the access controls that are linked to this data source.
   */
  private AccessControlConnectionResult accessControls;

  private RoleAssignmentConnectionResult roleAssignments;

  /**
   * List the owners of the data source. By default (if `filter` is not set), only manually-assigned (deletable) owners are returned; pass `filter: { sources: [Manual, DerivedFromCollibra, DerivedOther] }` to also include owners derived from a source system's configuration.
   */
  private List<RoleAssignmentTo> owners;

  /**
   * List the owners of the data source, each paired with the source(s) it was assigned from.
   */
  private RoleOwnerAssignmentConnectionResult ownerAssignments;

  /**
   * The most recent query start time in the retained query history of this data source, or null when none is retained.
   */
  private Instant usageLastUsed;

  /**
   * The oldest query start time in the retained query history of this data source, or null when none is retained. Bounded by usage retention, so this is the start of the window that can still be inspected rather than the first use ever recorded.
   */
  private Instant usageFirstUsed;

  /**
   * How current the usage behind this data source's metrics is.
   */
  private DataSourceUsageCompleteness usageCompleteness;

  /**
   * Contains information about synchronization of this data source.
   */
  private DataSourceSyncInformation syncInformation;

  /**
   * The time at which the data objects of this data source were last successfully synced.
   */
  private Instant dataSourceLastSuccessfulSync;

  private Instant dataUsageLastSuccessfulSync;

  /**
   * The time at which the identities of this data source were last successfully synced.
   */
  private Instant identitiesLastSuccessfulSync;

  /**
   * The time at which the access controls of this data source were last successfully synced.
   */
  private Instant accessControlsFromTargetLastSuccessfulSync;

  /**
   * The time at which the access controls to this data source were last successfully synced.
   */
  private Instant accessControlsToTargetLastSuccessfulSync;

  private Instant lastSyncAttempt;

  /**
   * The optional parent data source.
   */
  private DataSource _parent;

  /**
   * The optional children data sources.
   */
  private List<DataSource> children;

  /**
   * The information about the last synchronization job.
   */
  private JobResult lastJob;

  /**
   * The list of synchronization jobs.
   */
  private JobConnectionResult jobs;

  /**
   * True when a sync request was handed to Edge and is still awaiting pickup within the job timeout. False when Edge could not be triggered (e.g. the site is down), so the sync can be triggered again.
   */
  private boolean hasQueuedSyncRequests;

  /**
   * Lists the accounts of the current user in the given data source.
   */
  private AccountConnectionResult accountsForCurrentUser;

  private boolean shouldShowNamingHint;

  /**
   * Retrieves the synchronization configuration settings for this data source.
   */
  private DataSourceLinkedEdgeSiteInfoResult edgeSiteInfo;

  /**
   * The delegated OAuth credential of this data source. Null when none is configured or the current user is not an owner or global admin.
   */
  private OAuthCredential oauthCredential;

  /**
   * The redirect URI to register as a Web platform redirect URI in the OAuth app of this data source. Null when the current user may not configure its OAuth credential.
   */
  private String oauthRedirectUri;

  /**
   * Retrieves the synchronization schedule settings for this data source.
   */
  private DataSourceSyncScheduleSettings syncSchedule;

  /**
   * The UUID of the System asset in Collibra Catalog.
   */
  private UUID catalogSystemId;

  /**
   * The data object type that is a valid attach point for a Collibra catalog system asset (e.g. 'metastore' for Databricks). Null if not configured.
   */
  private String catalogSystemDataObjectType;

  /**
   * Gets the default grant type for a specific grant category in this data source.
   */
  private String defaultGrantType;

  public DataSource() {
  }

  public DataSource(String id, String name, String description,
      List<ApplicationPermission> currentPermissions, Instant createdAt, Instant modifiedAt,
      Instant accessLastChanged, boolean supportsColumnMasking, boolean supportsRowFiltering,
      boolean supportsColumnFiltering, boolean supportsDataSharing,
      List<DataSourceFeatures> supportedFeatures, boolean hasAcl,
      List<DataObjectType> dataObjectTypes, List<AccessControlType> accessControlTypes,
      String scimAccessControlType, String type, boolean system, String icon,
      boolean canRequestAccess, List<String> canRequestAccessToTypes,
      MaskingMetadata maskingMetadata, FilterMetadata filterMetadata, ShareMetadata shareMetadata,
      TagConnectionResult tags, DataObjectConnectionResult dataObjects, DataObject childDataObject,
      AccessControlConnectionResult accessControls, RoleAssignmentConnectionResult roleAssignments,
      List<RoleAssignmentTo> owners, RoleOwnerAssignmentConnectionResult ownerAssignments,
      Instant usageLastUsed, Instant usageFirstUsed, DataSourceUsageCompleteness usageCompleteness,
      DataSourceSyncInformation syncInformation, Instant dataSourceLastSuccessfulSync,
      Instant dataUsageLastSuccessfulSync, Instant identitiesLastSuccessfulSync,
      Instant accessControlsFromTargetLastSuccessfulSync,
      Instant accessControlsToTargetLastSuccessfulSync, Instant lastSyncAttempt, DataSource _parent,
      List<DataSource> children, JobResult lastJob, JobConnectionResult jobs,
      boolean hasQueuedSyncRequests, AccountConnectionResult accountsForCurrentUser,
      boolean shouldShowNamingHint, DataSourceLinkedEdgeSiteInfoResult edgeSiteInfo,
      OAuthCredential oauthCredential, String oauthRedirectUri,
      DataSourceSyncScheduleSettings syncSchedule, UUID catalogSystemId,
      String catalogSystemDataObjectType, String defaultGrantType) {
    this.id = id;
    this.name = name;
    this.description = description;
    this.currentPermissions = currentPermissions;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.accessLastChanged = accessLastChanged;
    this.supportsColumnMasking = supportsColumnMasking;
    this.supportsRowFiltering = supportsRowFiltering;
    this.supportsColumnFiltering = supportsColumnFiltering;
    this.supportsDataSharing = supportsDataSharing;
    this.supportedFeatures = supportedFeatures;
    this.hasAcl = hasAcl;
    this.dataObjectTypes = dataObjectTypes;
    this.accessControlTypes = accessControlTypes;
    this.scimAccessControlType = scimAccessControlType;
    this.type = type;
    this.system = system;
    this.icon = icon;
    this.canRequestAccess = canRequestAccess;
    this.canRequestAccessToTypes = canRequestAccessToTypes;
    this.maskingMetadata = maskingMetadata;
    this.filterMetadata = filterMetadata;
    this.shareMetadata = shareMetadata;
    this.tags = tags;
    this.dataObjects = dataObjects;
    this.childDataObject = childDataObject;
    this.accessControls = accessControls;
    this.roleAssignments = roleAssignments;
    this.owners = owners;
    this.ownerAssignments = ownerAssignments;
    this.usageLastUsed = usageLastUsed;
    this.usageFirstUsed = usageFirstUsed;
    this.usageCompleteness = usageCompleteness;
    this.syncInformation = syncInformation;
    this.dataSourceLastSuccessfulSync = dataSourceLastSuccessfulSync;
    this.dataUsageLastSuccessfulSync = dataUsageLastSuccessfulSync;
    this.identitiesLastSuccessfulSync = identitiesLastSuccessfulSync;
    this.accessControlsFromTargetLastSuccessfulSync = accessControlsFromTargetLastSuccessfulSync;
    this.accessControlsToTargetLastSuccessfulSync = accessControlsToTargetLastSuccessfulSync;
    this.lastSyncAttempt = lastSyncAttempt;
    this._parent = _parent;
    this.children = children;
    this.lastJob = lastJob;
    this.jobs = jobs;
    this.hasQueuedSyncRequests = hasQueuedSyncRequests;
    this.accountsForCurrentUser = accountsForCurrentUser;
    this.shouldShowNamingHint = shouldShowNamingHint;
    this.edgeSiteInfo = edgeSiteInfo;
    this.oauthCredential = oauthCredential;
    this.oauthRedirectUri = oauthRedirectUri;
    this.syncSchedule = syncSchedule;
    this.catalogSystemId = catalogSystemId;
    this.catalogSystemDataObjectType = catalogSystemDataObjectType;
    this.defaultGrantType = defaultGrantType;
  }

  /**
   * The unique identifier of the data source.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The display name of the data source.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The description of the data source.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public List<ApplicationPermission> getCurrentPermissions() {
    return currentPermissions;
  }

  public void setCurrentPermissions(List<ApplicationPermission> currentPermissions) {
    this.currentPermissions = currentPermissions;
  }

  /**
   * Indicates when the data source was initially created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * Indicates when the data source was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  /**
   * Indicates when access controls in this data source were last modified.
   */
  public Instant getAccessLastChanged() {
    return accessLastChanged;
  }

  public void setAccessLastChanged(Instant accessLastChanged) {
    this.accessLastChanged = accessLastChanged;
  }

  /**
   * If true, this data source supports column masking. This is set by the connector during a sync.
   */
  public boolean getSupportsColumnMasking() {
    return supportsColumnMasking;
  }

  public void setSupportsColumnMasking(boolean supportsColumnMasking) {
    this.supportsColumnMasking = supportsColumnMasking;
  }

  /**
   * If true, this data source supports row-level filtering. This is set by the connector during a sync.
   */
  public boolean getSupportsRowFiltering() {
    return supportsRowFiltering;
  }

  public void setSupportsRowFiltering(boolean supportsRowFiltering) {
    this.supportsRowFiltering = supportsRowFiltering;
  }

  public boolean getSupportsColumnFiltering() {
    return supportsColumnFiltering;
  }

  public void setSupportsColumnFiltering(boolean supportsColumnFiltering) {
    this.supportsColumnFiltering = supportsColumnFiltering;
  }

  public boolean getSupportsDataSharing() {
    return supportsDataSharing;
  }

  public void setSupportsDataSharing(boolean supportsDataSharing) {
    this.supportsDataSharing = supportsDataSharing;
  }

  /**
   * List of supported feature. This is set by the connector during a sync.
   */
  public List<DataSourceFeatures> getSupportedFeatures() {
    return supportedFeatures;
  }

  public void setSupportedFeatures(List<DataSourceFeatures> supportedFeatures) {
    this.supportedFeatures = supportedFeatures;
  }

  /**
   * If true, this data source has an access control type that is not a named entity (an ACL system). This is set by the connector during a sync.
   */
  public boolean getHasAcl() {
    return hasAcl;
  }

  public void setHasAcl(boolean hasAcl) {
    this.hasAcl = hasAcl;
  }

  /**
   * The list of data object types that are available in this data source. This is set by the connector during a sync.
   */
  public List<DataObjectType> getDataObjectTypes() {
    return dataObjectTypes;
  }

  public void setDataObjectTypes(List<DataObjectType> dataObjectTypes) {
    this.dataObjectTypes = dataObjectTypes;
  }

  /**
   * The list of access control types that are available in this data source. This is set by the connector during a sync.
   */
  public List<AccessControlType> getAccessControlTypes() {
    return accessControlTypes;
  }

  public void setAccessControlTypes(List<AccessControlType> accessControlTypes) {
    this.accessControlTypes = accessControlTypes;
  }

  /**
   * The access control type used to represent SCIM-provisioned groups in this data source. Must match the type of one of the [accessControlTypes]({{Types.AccessControlType}}). Null if not set.
   */
  public String getScimAccessControlType() {
    return scimAccessControlType;
  }

  public void setScimAccessControlType(String scimAccessControlType) {
    this.scimAccessControlType = scimAccessControlType;
  }

  /**
   * The type identifier of this data source. This is set by the connector during a sync.
   */
  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  /**
   * If true, this data source is provisioned by the system (e.g. the Collibra system data source) and cannot be edited, synced, or deleted.
   */
  public boolean getSystem() {
    return system;
  }

  public void setSystem(boolean system) {
    this.system = system;
  }

  public String getIcon() {
    return icon;
  }

  public void setIcon(String icon) {
    this.icon = icon;
  }

  public boolean getCanRequestAccess() {
    return canRequestAccess;
  }

  public void setCanRequestAccess(boolean canRequestAccess) {
    this.canRequestAccess = canRequestAccess;
  }

  public List<String> getCanRequestAccessToTypes() {
    return canRequestAccessToTypes;
  }

  public void setCanRequestAccessToTypes(List<String> canRequestAccessToTypes) {
    this.canRequestAccessToTypes = canRequestAccessToTypes;
  }

  /**
   * Contains meta data about how column masking works in this data source.
   */
  public MaskingMetadata getMaskingMetadata() {
    return maskingMetadata;
  }

  public void setMaskingMetadata(MaskingMetadata maskingMetadata) {
    this.maskingMetadata = maskingMetadata;
  }

  /**
   * Contains meta data about how row-level filtering works in this data source.
   */
  public FilterMetadata getFilterMetadata() {
    return filterMetadata;
  }

  public void setFilterMetadata(FilterMetadata filterMetadata) {
    this.filterMetadata = filterMetadata;
  }

  public ShareMetadata getShareMetadata() {
    return shareMetadata;
  }

  public void setShareMetadata(ShareMetadata shareMetadata) {
    this.shareMetadata = shareMetadata;
  }

  /**
   * List the tags that are set on this data source.
   */
  public TagConnectionResult getTags() {
    return tags;
  }

  public void setTags(TagConnectionResult tags) {
    this.tags = tags;
  }

  /**
   * List the data objects in this data source.
   */
  public DataObjectConnectionResult getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(DataObjectConnectionResult dataObjects) {
    this.dataObjects = dataObjects;
  }

  public DataObject getChildDataObject() {
    return childDataObject;
  }

  public void setChildDataObject(DataObject childDataObject) {
    this.childDataObject = childDataObject;
  }

  /**
   * List the access controls that are linked to this data source.
   */
  public AccessControlConnectionResult getAccessControls() {
    return accessControls;
  }

  public void setAccessControls(AccessControlConnectionResult accessControls) {
    this.accessControls = accessControls;
  }

  public RoleAssignmentConnectionResult getRoleAssignments() {
    return roleAssignments;
  }

  public void setRoleAssignments(RoleAssignmentConnectionResult roleAssignments) {
    this.roleAssignments = roleAssignments;
  }

  /**
   * List the owners of the data source. By default (if `filter` is not set), only manually-assigned (deletable) owners are returned; pass `filter: { sources: [Manual, DerivedFromCollibra, DerivedOther] }` to also include owners derived from a source system's configuration.
   */
  public List<RoleAssignmentTo> getOwners() {
    return owners;
  }

  public void setOwners(List<RoleAssignmentTo> owners) {
    this.owners = owners;
  }

  /**
   * List the owners of the data source, each paired with the source(s) it was assigned from.
   */
  public RoleOwnerAssignmentConnectionResult getOwnerAssignments() {
    return ownerAssignments;
  }

  public void setOwnerAssignments(RoleOwnerAssignmentConnectionResult ownerAssignments) {
    this.ownerAssignments = ownerAssignments;
  }

  /**
   * The most recent query start time in the retained query history of this data source, or null when none is retained.
   */
  public Instant getUsageLastUsed() {
    return usageLastUsed;
  }

  public void setUsageLastUsed(Instant usageLastUsed) {
    this.usageLastUsed = usageLastUsed;
  }

  /**
   * The oldest query start time in the retained query history of this data source, or null when none is retained. Bounded by usage retention, so this is the start of the window that can still be inspected rather than the first use ever recorded.
   */
  public Instant getUsageFirstUsed() {
    return usageFirstUsed;
  }

  public void setUsageFirstUsed(Instant usageFirstUsed) {
    this.usageFirstUsed = usageFirstUsed;
  }

  /**
   * How current the usage behind this data source's metrics is.
   */
  public DataSourceUsageCompleteness getUsageCompleteness() {
    return usageCompleteness;
  }

  public void setUsageCompleteness(DataSourceUsageCompleteness usageCompleteness) {
    this.usageCompleteness = usageCompleteness;
  }

  /**
   * Contains information about synchronization of this data source.
   */
  public DataSourceSyncInformation getSyncInformation() {
    return syncInformation;
  }

  public void setSyncInformation(DataSourceSyncInformation syncInformation) {
    this.syncInformation = syncInformation;
  }

  /**
   * The time at which the data objects of this data source were last successfully synced.
   */
  public Instant getDataSourceLastSuccessfulSync() {
    return dataSourceLastSuccessfulSync;
  }

  public void setDataSourceLastSuccessfulSync(Instant dataSourceLastSuccessfulSync) {
    this.dataSourceLastSuccessfulSync = dataSourceLastSuccessfulSync;
  }

  public Instant getDataUsageLastSuccessfulSync() {
    return dataUsageLastSuccessfulSync;
  }

  public void setDataUsageLastSuccessfulSync(Instant dataUsageLastSuccessfulSync) {
    this.dataUsageLastSuccessfulSync = dataUsageLastSuccessfulSync;
  }

  /**
   * The time at which the identities of this data source were last successfully synced.
   */
  public Instant getIdentitiesLastSuccessfulSync() {
    return identitiesLastSuccessfulSync;
  }

  public void setIdentitiesLastSuccessfulSync(Instant identitiesLastSuccessfulSync) {
    this.identitiesLastSuccessfulSync = identitiesLastSuccessfulSync;
  }

  /**
   * The time at which the access controls of this data source were last successfully synced.
   */
  public Instant getAccessControlsFromTargetLastSuccessfulSync() {
    return accessControlsFromTargetLastSuccessfulSync;
  }

  public void setAccessControlsFromTargetLastSuccessfulSync(
      Instant accessControlsFromTargetLastSuccessfulSync) {
    this.accessControlsFromTargetLastSuccessfulSync = accessControlsFromTargetLastSuccessfulSync;
  }

  /**
   * The time at which the access controls to this data source were last successfully synced.
   */
  public Instant getAccessControlsToTargetLastSuccessfulSync() {
    return accessControlsToTargetLastSuccessfulSync;
  }

  public void setAccessControlsToTargetLastSuccessfulSync(
      Instant accessControlsToTargetLastSuccessfulSync) {
    this.accessControlsToTargetLastSuccessfulSync = accessControlsToTargetLastSuccessfulSync;
  }

  public Instant getLastSyncAttempt() {
    return lastSyncAttempt;
  }

  public void setLastSyncAttempt(Instant lastSyncAttempt) {
    this.lastSyncAttempt = lastSyncAttempt;
  }

  /**
   * The optional parent data source.
   */
  public DataSource getParent() {
    return _parent;
  }

  public void setParent(DataSource _parent) {
    this._parent = _parent;
  }

  /**
   * The optional children data sources.
   */
  public List<DataSource> getChildren() {
    return children;
  }

  public void setChildren(List<DataSource> children) {
    this.children = children;
  }

  /**
   * The information about the last synchronization job.
   */
  public JobResult getLastJob() {
    return lastJob;
  }

  public void setLastJob(JobResult lastJob) {
    this.lastJob = lastJob;
  }

  /**
   * The list of synchronization jobs.
   */
  public JobConnectionResult getJobs() {
    return jobs;
  }

  public void setJobs(JobConnectionResult jobs) {
    this.jobs = jobs;
  }

  /**
   * True when a sync request was handed to Edge and is still awaiting pickup within the job timeout. False when Edge could not be triggered (e.g. the site is down), so the sync can be triggered again.
   */
  public boolean getHasQueuedSyncRequests() {
    return hasQueuedSyncRequests;
  }

  public void setHasQueuedSyncRequests(boolean hasQueuedSyncRequests) {
    this.hasQueuedSyncRequests = hasQueuedSyncRequests;
  }

  /**
   * Lists the accounts of the current user in the given data source.
   */
  public AccountConnectionResult getAccountsForCurrentUser() {
    return accountsForCurrentUser;
  }

  public void setAccountsForCurrentUser(AccountConnectionResult accountsForCurrentUser) {
    this.accountsForCurrentUser = accountsForCurrentUser;
  }

  public boolean getShouldShowNamingHint() {
    return shouldShowNamingHint;
  }

  public void setShouldShowNamingHint(boolean shouldShowNamingHint) {
    this.shouldShowNamingHint = shouldShowNamingHint;
  }

  /**
   * Retrieves the synchronization configuration settings for this data source.
   */
  public DataSourceLinkedEdgeSiteInfoResult getEdgeSiteInfo() {
    return edgeSiteInfo;
  }

  public void setEdgeSiteInfo(DataSourceLinkedEdgeSiteInfoResult edgeSiteInfo) {
    this.edgeSiteInfo = edgeSiteInfo;
  }

  /**
   * The delegated OAuth credential of this data source. Null when none is configured or the current user is not an owner or global admin.
   */
  public OAuthCredential getOauthCredential() {
    return oauthCredential;
  }

  public void setOauthCredential(OAuthCredential oauthCredential) {
    this.oauthCredential = oauthCredential;
  }

  /**
   * The redirect URI to register as a Web platform redirect URI in the OAuth app of this data source. Null when the current user may not configure its OAuth credential.
   */
  public String getOauthRedirectUri() {
    return oauthRedirectUri;
  }

  public void setOauthRedirectUri(String oauthRedirectUri) {
    this.oauthRedirectUri = oauthRedirectUri;
  }

  /**
   * Retrieves the synchronization schedule settings for this data source.
   */
  public DataSourceSyncScheduleSettings getSyncSchedule() {
    return syncSchedule;
  }

  public void setSyncSchedule(DataSourceSyncScheduleSettings syncSchedule) {
    this.syncSchedule = syncSchedule;
  }

  /**
   * The UUID of the System asset in Collibra Catalog.
   */
  public UUID getCatalogSystemId() {
    return catalogSystemId;
  }

  public void setCatalogSystemId(UUID catalogSystemId) {
    this.catalogSystemId = catalogSystemId;
  }

  /**
   * The data object type that is a valid attach point for a Collibra catalog system asset (e.g. 'metastore' for Databricks). Null if not configured.
   */
  public String getCatalogSystemDataObjectType() {
    return catalogSystemDataObjectType;
  }

  public void setCatalogSystemDataObjectType(String catalogSystemDataObjectType) {
    this.catalogSystemDataObjectType = catalogSystemDataObjectType;
  }

  /**
   * Gets the default grant type for a specific grant category in this data source.
   */
  public String getDefaultGrantType() {
    return defaultGrantType;
  }

  public void setDefaultGrantType(String defaultGrantType) {
    this.defaultGrantType = defaultGrantType;
  }

  @Override
  public String toString() {
    return "DataSource{id='" + id + "', name='" + name + "', description='" + description + "', currentPermissions='" + currentPermissions + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', accessLastChanged='" + accessLastChanged + "', supportsColumnMasking='" + supportsColumnMasking + "', supportsRowFiltering='" + supportsRowFiltering + "', supportsColumnFiltering='" + supportsColumnFiltering + "', supportsDataSharing='" + supportsDataSharing + "', supportedFeatures='" + supportedFeatures + "', hasAcl='" + hasAcl + "', dataObjectTypes='" + dataObjectTypes + "', accessControlTypes='" + accessControlTypes + "', scimAccessControlType='" + scimAccessControlType + "', type='" + type + "', system='" + system + "', icon='" + icon + "', canRequestAccess='" + canRequestAccess + "', canRequestAccessToTypes='" + canRequestAccessToTypes + "', maskingMetadata='" + maskingMetadata + "', filterMetadata='" + filterMetadata + "', shareMetadata='" + shareMetadata + "', tags='" + tags + "', dataObjects='" + dataObjects + "', childDataObject='" + childDataObject + "', accessControls='" + accessControls + "', roleAssignments='" + roleAssignments + "', owners='" + owners + "', ownerAssignments='" + ownerAssignments + "', usageLastUsed='" + usageLastUsed + "', usageFirstUsed='" + usageFirstUsed + "', usageCompleteness='" + usageCompleteness + "', syncInformation='" + syncInformation + "', dataSourceLastSuccessfulSync='" + dataSourceLastSuccessfulSync + "', dataUsageLastSuccessfulSync='" + dataUsageLastSuccessfulSync + "', identitiesLastSuccessfulSync='" + identitiesLastSuccessfulSync + "', accessControlsFromTargetLastSuccessfulSync='" + accessControlsFromTargetLastSuccessfulSync + "', accessControlsToTargetLastSuccessfulSync='" + accessControlsToTargetLastSuccessfulSync + "', lastSyncAttempt='" + lastSyncAttempt + "', parent='" + _parent + "', children='" + children + "', lastJob='" + lastJob + "', jobs='" + jobs + "', hasQueuedSyncRequests='" + hasQueuedSyncRequests + "', accountsForCurrentUser='" + accountsForCurrentUser + "', shouldShowNamingHint='" + shouldShowNamingHint + "', edgeSiteInfo='" + edgeSiteInfo + "', oauthCredential='" + oauthCredential + "', oauthRedirectUri='" + oauthRedirectUri + "', syncSchedule='" + syncSchedule + "', catalogSystemId='" + catalogSystemId + "', catalogSystemDataObjectType='" + catalogSystemDataObjectType + "', defaultGrantType='" + defaultGrantType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSource that = (DataSource) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(currentPermissions, that.currentPermissions) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(accessLastChanged, that.accessLastChanged) &&
        supportsColumnMasking == that.supportsColumnMasking &&
        supportsRowFiltering == that.supportsRowFiltering &&
        supportsColumnFiltering == that.supportsColumnFiltering &&
        supportsDataSharing == that.supportsDataSharing &&
        Objects.equals(supportedFeatures, that.supportedFeatures) &&
        hasAcl == that.hasAcl &&
        Objects.equals(dataObjectTypes, that.dataObjectTypes) &&
        Objects.equals(accessControlTypes, that.accessControlTypes) &&
        Objects.equals(scimAccessControlType, that.scimAccessControlType) &&
        Objects.equals(type, that.type) &&
        system == that.system &&
        Objects.equals(icon, that.icon) &&
        canRequestAccess == that.canRequestAccess &&
        Objects.equals(canRequestAccessToTypes, that.canRequestAccessToTypes) &&
        Objects.equals(maskingMetadata, that.maskingMetadata) &&
        Objects.equals(filterMetadata, that.filterMetadata) &&
        Objects.equals(shareMetadata, that.shareMetadata) &&
        Objects.equals(tags, that.tags) &&
        Objects.equals(dataObjects, that.dataObjects) &&
        Objects.equals(childDataObject, that.childDataObject) &&
        Objects.equals(accessControls, that.accessControls) &&
        Objects.equals(roleAssignments, that.roleAssignments) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(ownerAssignments, that.ownerAssignments) &&
        Objects.equals(usageLastUsed, that.usageLastUsed) &&
        Objects.equals(usageFirstUsed, that.usageFirstUsed) &&
        Objects.equals(usageCompleteness, that.usageCompleteness) &&
        Objects.equals(syncInformation, that.syncInformation) &&
        Objects.equals(dataSourceLastSuccessfulSync, that.dataSourceLastSuccessfulSync) &&
        Objects.equals(dataUsageLastSuccessfulSync, that.dataUsageLastSuccessfulSync) &&
        Objects.equals(identitiesLastSuccessfulSync, that.identitiesLastSuccessfulSync) &&
        Objects.equals(accessControlsFromTargetLastSuccessfulSync, that.accessControlsFromTargetLastSuccessfulSync) &&
        Objects.equals(accessControlsToTargetLastSuccessfulSync, that.accessControlsToTargetLastSuccessfulSync) &&
        Objects.equals(lastSyncAttempt, that.lastSyncAttempt) &&
        Objects.equals(_parent, that._parent) &&
        Objects.equals(children, that.children) &&
        Objects.equals(lastJob, that.lastJob) &&
        Objects.equals(jobs, that.jobs) &&
        hasQueuedSyncRequests == that.hasQueuedSyncRequests &&
        Objects.equals(accountsForCurrentUser, that.accountsForCurrentUser) &&
        shouldShowNamingHint == that.shouldShowNamingHint &&
        Objects.equals(edgeSiteInfo, that.edgeSiteInfo) &&
        Objects.equals(oauthCredential, that.oauthCredential) &&
        Objects.equals(oauthRedirectUri, that.oauthRedirectUri) &&
        Objects.equals(syncSchedule, that.syncSchedule) &&
        Objects.equals(catalogSystemId, that.catalogSystemId) &&
        Objects.equals(catalogSystemDataObjectType, that.catalogSystemDataObjectType) &&
        Objects.equals(defaultGrantType, that.defaultGrantType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, description, currentPermissions, createdAt, modifiedAt, accessLastChanged, supportsColumnMasking, supportsRowFiltering, supportsColumnFiltering, supportsDataSharing, supportedFeatures, hasAcl, dataObjectTypes, accessControlTypes, scimAccessControlType, type, system, icon, canRequestAccess, canRequestAccessToTypes, maskingMetadata, filterMetadata, shareMetadata, tags, dataObjects, childDataObject, accessControls, roleAssignments, owners, ownerAssignments, usageLastUsed, usageFirstUsed, usageCompleteness, syncInformation, dataSourceLastSuccessfulSync, dataUsageLastSuccessfulSync, identitiesLastSuccessfulSync, accessControlsFromTargetLastSuccessfulSync, accessControlsToTargetLastSuccessfulSync, lastSyncAttempt, _parent, children, lastJob, jobs, hasQueuedSyncRequests, accountsForCurrentUser, shouldShowNamingHint, edgeSiteInfo, oauthCredential, oauthRedirectUri, syncSchedule, catalogSystemId, catalogSystemDataObjectType, defaultGrantType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The unique identifier of the data source.
     */
    private String id;

    /**
     * The display name of the data source.
     */
    private String name;

    /**
     * The description of the data source.
     */
    private String description;

    private List<ApplicationPermission> currentPermissions;

    /**
     * Indicates when the data source was initially created.
     */
    private Instant createdAt;

    /**
     * Indicates when the data source was last modified.
     */
    private Instant modifiedAt;

    /**
     * Indicates when access controls in this data source were last modified.
     */
    private Instant accessLastChanged;

    /**
     * If true, this data source supports column masking. This is set by the connector during a sync.
     */
    private boolean supportsColumnMasking;

    /**
     * If true, this data source supports row-level filtering. This is set by the connector during a sync.
     */
    private boolean supportsRowFiltering;

    private boolean supportsColumnFiltering;

    private boolean supportsDataSharing;

    /**
     * List of supported feature. This is set by the connector during a sync.
     */
    private List<DataSourceFeatures> supportedFeatures;

    /**
     * If true, this data source has an access control type that is not a named entity (an ACL system). This is set by the connector during a sync.
     */
    private boolean hasAcl;

    /**
     * The list of data object types that are available in this data source. This is set by the connector during a sync.
     */
    private List<DataObjectType> dataObjectTypes;

    /**
     * The list of access control types that are available in this data source. This is set by the connector during a sync.
     */
    private List<AccessControlType> accessControlTypes;

    /**
     * The access control type used to represent SCIM-provisioned groups in this data source. Must match the type of one of the [accessControlTypes]({{Types.AccessControlType}}). Null if not set.
     */
    private String scimAccessControlType;

    /**
     * The type identifier of this data source. This is set by the connector during a sync.
     */
    private String type;

    /**
     * If true, this data source is provisioned by the system (e.g. the Collibra system data source) and cannot be edited, synced, or deleted.
     */
    private boolean system;

    private String icon;

    private boolean canRequestAccess;

    private List<String> canRequestAccessToTypes;

    /**
     * Contains meta data about how column masking works in this data source.
     */
    private MaskingMetadata maskingMetadata;

    /**
     * Contains meta data about how row-level filtering works in this data source.
     */
    private FilterMetadata filterMetadata;

    private ShareMetadata shareMetadata;

    /**
     * List the tags that are set on this data source.
     */
    private TagConnectionResult tags;

    /**
     * List the data objects in this data source.
     */
    private DataObjectConnectionResult dataObjects;

    private DataObject childDataObject;

    /**
     * List the access controls that are linked to this data source.
     */
    private AccessControlConnectionResult accessControls;

    private RoleAssignmentConnectionResult roleAssignments;

    /**
     * List the owners of the data source. By default (if `filter` is not set), only manually-assigned (deletable) owners are returned; pass `filter: { sources: [Manual, DerivedFromCollibra, DerivedOther] }` to also include owners derived from a source system's configuration.
     */
    private List<RoleAssignmentTo> owners;

    /**
     * List the owners of the data source, each paired with the source(s) it was assigned from.
     */
    private RoleOwnerAssignmentConnectionResult ownerAssignments;

    /**
     * The most recent query start time in the retained query history of this data source, or null when none is retained.
     */
    private Instant usageLastUsed;

    /**
     * The oldest query start time in the retained query history of this data source, or null when none is retained. Bounded by usage retention, so this is the start of the window that can still be inspected rather than the first use ever recorded.
     */
    private Instant usageFirstUsed;

    /**
     * How current the usage behind this data source's metrics is.
     */
    private DataSourceUsageCompleteness usageCompleteness;

    /**
     * Contains information about synchronization of this data source.
     */
    private DataSourceSyncInformation syncInformation;

    /**
     * The time at which the data objects of this data source were last successfully synced.
     */
    private Instant dataSourceLastSuccessfulSync;

    private Instant dataUsageLastSuccessfulSync;

    /**
     * The time at which the identities of this data source were last successfully synced.
     */
    private Instant identitiesLastSuccessfulSync;

    /**
     * The time at which the access controls of this data source were last successfully synced.
     */
    private Instant accessControlsFromTargetLastSuccessfulSync;

    /**
     * The time at which the access controls to this data source were last successfully synced.
     */
    private Instant accessControlsToTargetLastSuccessfulSync;

    private Instant lastSyncAttempt;

    /**
     * The optional parent data source.
     */
    private DataSource _parent;

    /**
     * The optional children data sources.
     */
    private List<DataSource> children;

    /**
     * The information about the last synchronization job.
     */
    private JobResult lastJob;

    /**
     * The list of synchronization jobs.
     */
    private JobConnectionResult jobs;

    /**
     * True when a sync request was handed to Edge and is still awaiting pickup within the job timeout. False when Edge could not be triggered (e.g. the site is down), so the sync can be triggered again.
     */
    private boolean hasQueuedSyncRequests;

    /**
     * Lists the accounts of the current user in the given data source.
     */
    private AccountConnectionResult accountsForCurrentUser;

    private boolean shouldShowNamingHint;

    /**
     * Retrieves the synchronization configuration settings for this data source.
     */
    private DataSourceLinkedEdgeSiteInfoResult edgeSiteInfo;

    /**
     * The delegated OAuth credential of this data source. Null when none is configured or the current user is not an owner or global admin.
     */
    private OAuthCredential oauthCredential;

    /**
     * The redirect URI to register as a Web platform redirect URI in the OAuth app of this data source. Null when the current user may not configure its OAuth credential.
     */
    private String oauthRedirectUri;

    /**
     * Retrieves the synchronization schedule settings for this data source.
     */
    private DataSourceSyncScheduleSettings syncSchedule;

    /**
     * The UUID of the System asset in Collibra Catalog.
     */
    private UUID catalogSystemId;

    /**
     * The data object type that is a valid attach point for a Collibra catalog system asset (e.g. 'metastore' for Databricks). Null if not configured.
     */
    private String catalogSystemDataObjectType;

    /**
     * Gets the default grant type for a specific grant category in this data source.
     */
    private String defaultGrantType;

    public DataSource build() {
      DataSource result = new DataSource();
      result.id = this.id;
      result.name = this.name;
      result.description = this.description;
      result.currentPermissions = this.currentPermissions;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.accessLastChanged = this.accessLastChanged;
      result.supportsColumnMasking = this.supportsColumnMasking;
      result.supportsRowFiltering = this.supportsRowFiltering;
      result.supportsColumnFiltering = this.supportsColumnFiltering;
      result.supportsDataSharing = this.supportsDataSharing;
      result.supportedFeatures = this.supportedFeatures;
      result.hasAcl = this.hasAcl;
      result.dataObjectTypes = this.dataObjectTypes;
      result.accessControlTypes = this.accessControlTypes;
      result.scimAccessControlType = this.scimAccessControlType;
      result.type = this.type;
      result.system = this.system;
      result.icon = this.icon;
      result.canRequestAccess = this.canRequestAccess;
      result.canRequestAccessToTypes = this.canRequestAccessToTypes;
      result.maskingMetadata = this.maskingMetadata;
      result.filterMetadata = this.filterMetadata;
      result.shareMetadata = this.shareMetadata;
      result.tags = this.tags;
      result.dataObjects = this.dataObjects;
      result.childDataObject = this.childDataObject;
      result.accessControls = this.accessControls;
      result.roleAssignments = this.roleAssignments;
      result.owners = this.owners;
      result.ownerAssignments = this.ownerAssignments;
      result.usageLastUsed = this.usageLastUsed;
      result.usageFirstUsed = this.usageFirstUsed;
      result.usageCompleteness = this.usageCompleteness;
      result.syncInformation = this.syncInformation;
      result.dataSourceLastSuccessfulSync = this.dataSourceLastSuccessfulSync;
      result.dataUsageLastSuccessfulSync = this.dataUsageLastSuccessfulSync;
      result.identitiesLastSuccessfulSync = this.identitiesLastSuccessfulSync;
      result.accessControlsFromTargetLastSuccessfulSync = this.accessControlsFromTargetLastSuccessfulSync;
      result.accessControlsToTargetLastSuccessfulSync = this.accessControlsToTargetLastSuccessfulSync;
      result.lastSyncAttempt = this.lastSyncAttempt;
      result._parent = this._parent;
      result.children = this.children;
      result.lastJob = this.lastJob;
      result.jobs = this.jobs;
      result.hasQueuedSyncRequests = this.hasQueuedSyncRequests;
      result.accountsForCurrentUser = this.accountsForCurrentUser;
      result.shouldShowNamingHint = this.shouldShowNamingHint;
      result.edgeSiteInfo = this.edgeSiteInfo;
      result.oauthCredential = this.oauthCredential;
      result.oauthRedirectUri = this.oauthRedirectUri;
      result.syncSchedule = this.syncSchedule;
      result.catalogSystemId = this.catalogSystemId;
      result.catalogSystemDataObjectType = this.catalogSystemDataObjectType;
      result.defaultGrantType = this.defaultGrantType;
      return result;
    }

    /**
     * The unique identifier of the data source.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The display name of the data source.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The description of the data source.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder currentPermissions(List<ApplicationPermission> currentPermissions) {
      this.currentPermissions = currentPermissions;
      return this;
    }

    /**
     * Indicates when the data source was initially created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * Indicates when the data source was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    /**
     * Indicates when access controls in this data source were last modified.
     */
    public Builder accessLastChanged(Instant accessLastChanged) {
      this.accessLastChanged = accessLastChanged;
      return this;
    }

    /**
     * If true, this data source supports column masking. This is set by the connector during a sync.
     */
    public Builder supportsColumnMasking(boolean supportsColumnMasking) {
      this.supportsColumnMasking = supportsColumnMasking;
      return this;
    }

    /**
     * If true, this data source supports row-level filtering. This is set by the connector during a sync.
     */
    public Builder supportsRowFiltering(boolean supportsRowFiltering) {
      this.supportsRowFiltering = supportsRowFiltering;
      return this;
    }

    public Builder supportsColumnFiltering(boolean supportsColumnFiltering) {
      this.supportsColumnFiltering = supportsColumnFiltering;
      return this;
    }

    public Builder supportsDataSharing(boolean supportsDataSharing) {
      this.supportsDataSharing = supportsDataSharing;
      return this;
    }

    /**
     * List of supported feature. This is set by the connector during a sync.
     */
    public Builder supportedFeatures(List<DataSourceFeatures> supportedFeatures) {
      this.supportedFeatures = supportedFeatures;
      return this;
    }

    /**
     * If true, this data source has an access control type that is not a named entity (an ACL system). This is set by the connector during a sync.
     */
    public Builder hasAcl(boolean hasAcl) {
      this.hasAcl = hasAcl;
      return this;
    }

    /**
     * The list of data object types that are available in this data source. This is set by the connector during a sync.
     */
    public Builder dataObjectTypes(List<DataObjectType> dataObjectTypes) {
      this.dataObjectTypes = dataObjectTypes;
      return this;
    }

    /**
     * The list of access control types that are available in this data source. This is set by the connector during a sync.
     */
    public Builder accessControlTypes(List<AccessControlType> accessControlTypes) {
      this.accessControlTypes = accessControlTypes;
      return this;
    }

    /**
     * The access control type used to represent SCIM-provisioned groups in this data source. Must match the type of one of the [accessControlTypes]({{Types.AccessControlType}}). Null if not set.
     */
    public Builder scimAccessControlType(String scimAccessControlType) {
      this.scimAccessControlType = scimAccessControlType;
      return this;
    }

    /**
     * The type identifier of this data source. This is set by the connector during a sync.
     */
    public Builder type(String type) {
      this.type = type;
      return this;
    }

    /**
     * If true, this data source is provisioned by the system (e.g. the Collibra system data source) and cannot be edited, synced, or deleted.
     */
    public Builder system(boolean system) {
      this.system = system;
      return this;
    }

    public Builder icon(String icon) {
      this.icon = icon;
      return this;
    }

    public Builder canRequestAccess(boolean canRequestAccess) {
      this.canRequestAccess = canRequestAccess;
      return this;
    }

    public Builder canRequestAccessToTypes(List<String> canRequestAccessToTypes) {
      this.canRequestAccessToTypes = canRequestAccessToTypes;
      return this;
    }

    /**
     * Contains meta data about how column masking works in this data source.
     */
    public Builder maskingMetadata(MaskingMetadata maskingMetadata) {
      this.maskingMetadata = maskingMetadata;
      return this;
    }

    /**
     * Contains meta data about how row-level filtering works in this data source.
     */
    public Builder filterMetadata(FilterMetadata filterMetadata) {
      this.filterMetadata = filterMetadata;
      return this;
    }

    public Builder shareMetadata(ShareMetadata shareMetadata) {
      this.shareMetadata = shareMetadata;
      return this;
    }

    /**
     * List the tags that are set on this data source.
     */
    public Builder tags(TagConnectionResult tags) {
      this.tags = tags;
      return this;
    }

    /**
     * List the data objects in this data source.
     */
    public Builder dataObjects(DataObjectConnectionResult dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }

    public Builder childDataObject(DataObject childDataObject) {
      this.childDataObject = childDataObject;
      return this;
    }

    /**
     * List the access controls that are linked to this data source.
     */
    public Builder accessControls(AccessControlConnectionResult accessControls) {
      this.accessControls = accessControls;
      return this;
    }

    public Builder roleAssignments(RoleAssignmentConnectionResult roleAssignments) {
      this.roleAssignments = roleAssignments;
      return this;
    }

    /**
     * List the owners of the data source. By default (if `filter` is not set), only manually-assigned (deletable) owners are returned; pass `filter: { sources: [Manual, DerivedFromCollibra, DerivedOther] }` to also include owners derived from a source system's configuration.
     */
    public Builder owners(List<RoleAssignmentTo> owners) {
      this.owners = owners;
      return this;
    }

    /**
     * List the owners of the data source, each paired with the source(s) it was assigned from.
     */
    public Builder ownerAssignments(RoleOwnerAssignmentConnectionResult ownerAssignments) {
      this.ownerAssignments = ownerAssignments;
      return this;
    }

    /**
     * The most recent query start time in the retained query history of this data source, or null when none is retained.
     */
    public Builder usageLastUsed(Instant usageLastUsed) {
      this.usageLastUsed = usageLastUsed;
      return this;
    }

    /**
     * The oldest query start time in the retained query history of this data source, or null when none is retained. Bounded by usage retention, so this is the start of the window that can still be inspected rather than the first use ever recorded.
     */
    public Builder usageFirstUsed(Instant usageFirstUsed) {
      this.usageFirstUsed = usageFirstUsed;
      return this;
    }

    /**
     * How current the usage behind this data source's metrics is.
     */
    public Builder usageCompleteness(DataSourceUsageCompleteness usageCompleteness) {
      this.usageCompleteness = usageCompleteness;
      return this;
    }

    /**
     * Contains information about synchronization of this data source.
     */
    public Builder syncInformation(DataSourceSyncInformation syncInformation) {
      this.syncInformation = syncInformation;
      return this;
    }

    /**
     * The time at which the data objects of this data source were last successfully synced.
     */
    public Builder dataSourceLastSuccessfulSync(Instant dataSourceLastSuccessfulSync) {
      this.dataSourceLastSuccessfulSync = dataSourceLastSuccessfulSync;
      return this;
    }

    public Builder dataUsageLastSuccessfulSync(Instant dataUsageLastSuccessfulSync) {
      this.dataUsageLastSuccessfulSync = dataUsageLastSuccessfulSync;
      return this;
    }

    /**
     * The time at which the identities of this data source were last successfully synced.
     */
    public Builder identitiesLastSuccessfulSync(Instant identitiesLastSuccessfulSync) {
      this.identitiesLastSuccessfulSync = identitiesLastSuccessfulSync;
      return this;
    }

    /**
     * The time at which the access controls of this data source were last successfully synced.
     */
    public Builder accessControlsFromTargetLastSuccessfulSync(
        Instant accessControlsFromTargetLastSuccessfulSync) {
      this.accessControlsFromTargetLastSuccessfulSync = accessControlsFromTargetLastSuccessfulSync;
      return this;
    }

    /**
     * The time at which the access controls to this data source were last successfully synced.
     */
    public Builder accessControlsToTargetLastSuccessfulSync(
        Instant accessControlsToTargetLastSuccessfulSync) {
      this.accessControlsToTargetLastSuccessfulSync = accessControlsToTargetLastSuccessfulSync;
      return this;
    }

    public Builder lastSyncAttempt(Instant lastSyncAttempt) {
      this.lastSyncAttempt = lastSyncAttempt;
      return this;
    }

    /**
     * The optional parent data source.
     */
    public Builder _parent(DataSource _parent) {
      this._parent = _parent;
      return this;
    }

    /**
     * The optional children data sources.
     */
    public Builder children(List<DataSource> children) {
      this.children = children;
      return this;
    }

    /**
     * The information about the last synchronization job.
     */
    public Builder lastJob(JobResult lastJob) {
      this.lastJob = lastJob;
      return this;
    }

    /**
     * The list of synchronization jobs.
     */
    public Builder jobs(JobConnectionResult jobs) {
      this.jobs = jobs;
      return this;
    }

    /**
     * True when a sync request was handed to Edge and is still awaiting pickup within the job timeout. False when Edge could not be triggered (e.g. the site is down), so the sync can be triggered again.
     */
    public Builder hasQueuedSyncRequests(boolean hasQueuedSyncRequests) {
      this.hasQueuedSyncRequests = hasQueuedSyncRequests;
      return this;
    }

    /**
     * Lists the accounts of the current user in the given data source.
     */
    public Builder accountsForCurrentUser(AccountConnectionResult accountsForCurrentUser) {
      this.accountsForCurrentUser = accountsForCurrentUser;
      return this;
    }

    public Builder shouldShowNamingHint(boolean shouldShowNamingHint) {
      this.shouldShowNamingHint = shouldShowNamingHint;
      return this;
    }

    /**
     * Retrieves the synchronization configuration settings for this data source.
     */
    public Builder edgeSiteInfo(DataSourceLinkedEdgeSiteInfoResult edgeSiteInfo) {
      this.edgeSiteInfo = edgeSiteInfo;
      return this;
    }

    /**
     * The delegated OAuth credential of this data source. Null when none is configured or the current user is not an owner or global admin.
     */
    public Builder oauthCredential(OAuthCredential oauthCredential) {
      this.oauthCredential = oauthCredential;
      return this;
    }

    /**
     * The redirect URI to register as a Web platform redirect URI in the OAuth app of this data source. Null when the current user may not configure its OAuth credential.
     */
    public Builder oauthRedirectUri(String oauthRedirectUri) {
      this.oauthRedirectUri = oauthRedirectUri;
      return this;
    }

    /**
     * Retrieves the synchronization schedule settings for this data source.
     */
    public Builder syncSchedule(DataSourceSyncScheduleSettings syncSchedule) {
      this.syncSchedule = syncSchedule;
      return this;
    }

    /**
     * The UUID of the System asset in Collibra Catalog.
     */
    public Builder catalogSystemId(UUID catalogSystemId) {
      this.catalogSystemId = catalogSystemId;
      return this;
    }

    /**
     * The data object type that is a valid attach point for a Collibra catalog system asset (e.g. 'metastore' for Databricks). Null if not configured.
     */
    public Builder catalogSystemDataObjectType(String catalogSystemDataObjectType) {
      this.catalogSystemDataObjectType = catalogSystemDataObjectType;
      return this;
    }

    /**
     * Gets the default grant type for a specific grant category in this data source.
     */
    public Builder defaultGrantType(String defaultGrantType) {
      this.defaultGrantType = defaultGrantType;
      return this;
    }
  }
}
