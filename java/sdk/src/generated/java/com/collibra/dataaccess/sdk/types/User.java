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
 * Represents a user in Collibra Data Access. It can be a human user or a machine user (service account) which groups accounts in different data sources.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class User implements AccessControlMatchSideEffectWhoItem,
    AccessRequestAssigneeIdentity,
    AccessWhoItemItem,
    AuditRoleAssignmentTo,
    GraphItem,
    NextHopToUserResult,
    RoleAssignmentTo,
    SearchItem,
    UserResult {
  /**
   * The unique identifier for the user.
   */
  private String id;

  /**
   * The display name for the user.
   */
  private String name;

  /**
   * The email address for the user. This will be used to match new accounts. If the email address matches, the new accounts will be automatically added to the user.
   */
  private String email;

  /**
   * Deprecated: use accounts field filtered by the Collibra data source instead.
   */
  private String collibraUid;

  private String profilePicture;

  /**
   * Whether this user is a human user, a machine user (service account), or an internal DGC system account. System users are excluded from user lists and search by default.
   */
  private UserType type;

  private List<ApplicationPermission> currentPermissions;

  /**
   * The time at which this user object was first created.
   */
  private Instant createdAt;

  /**
   * The time at which this user object was last modified.
   */
  private Instant modifiedAt;

  private User delegateTo;

  private Instant delegationStart;

  private Instant delegationEnd;

  private User delegationActiveTo;

  private List<User> activeDelegations;

  /**
   * The number of accounts this user has.
   */
  private Count numberOfAccounts;

  /**
   * List the accounts this user has in the different data sources.
   */
  private AccountConnectionResult accounts;

  /**
   * List the data sources in which this user has an account.
   */
  private DataSourceConnectionResult dataSources;

  /**
   * Whether this user holds an account in every data source selected by the filter. True when the filter selects no data source.
   */
  private Boolean hasAccountInAllDataSources;

  /**
   * List the tags that are directly assigned to the user.
   */
  private TagConnectionResult tags;

  /**
   * List the tags that are assigned to the user or any of the groups the user is in.
   */
  private TagConnectionResult allTags;

  /**
   * Returns the number of data objects that this user has access to.
   */
  private CountResult numberOfDistinctAccess;

  /**
   * List the data objects that this user has access to, together with the permissions the user has on these data objects. Access acquired only through deleted/inactive access controls, or through access controls whose type is not Grant, GrantVariation or Group, is not returned.
   */
  private GroupedUserAccessReturnItemConnectionResult distinctAccess;

  /**
   * Returns the number of usable data objects that this user has access to. Uses the same definition of usable access as the Insights access metric, evaluated on the live graph.
   */
  private CountResult numberOfUsableDataObjects;

  /**
   * List the usable data objects that this user has access to: objects whose type the data source marks as usable, reached directly or by inheriting a grant on a parent. Reflects the live graph, so it can differ briefly from the Insights access metric, which is calculated periodically.
   */
  private UsableAccessItemConnectionResult usableDataObjects;

  private DataUsageConnectionResult usageInsightsByAccessControl;

  private DataUsageConnectionResult usageInsightsByDataObject;

  /**
   * The insights of this user on earlier days. Up to 90 points, so request it for the rows on screen.
   */
  private UserInsightsHistoryResult insightsHistory;

  /**
   * How the hits in the usage window split between objects usageInsightsByDataObject can list and objects it cannot, such as row access policies. Only the dataSourceId filter applies; search narrows the table, not the coverage.
   */
  private UsageInsightsCoverageResult usageInsightsCoverage;

  /**
   * List the access controls that this user is a beneficiary of.
   */
  private AccessControlConnectionResult accessControls;

  private RoleAssignmentConnectionResult roleAssignments;

  private PromiseDetailsConnectionResult availablePromises;

  public User() {
  }

  public User(String id, String name, String email, String collibraUid, String profilePicture,
      UserType type, List<ApplicationPermission> currentPermissions, Instant createdAt,
      Instant modifiedAt, User delegateTo, Instant delegationStart, Instant delegationEnd,
      User delegationActiveTo, List<User> activeDelegations, Count numberOfAccounts,
      AccountConnectionResult accounts, DataSourceConnectionResult dataSources,
      Boolean hasAccountInAllDataSources, TagConnectionResult tags, TagConnectionResult allTags,
      CountResult numberOfDistinctAccess,
      GroupedUserAccessReturnItemConnectionResult distinctAccess,
      CountResult numberOfUsableDataObjects, UsableAccessItemConnectionResult usableDataObjects,
      DataUsageConnectionResult usageInsightsByAccessControl,
      DataUsageConnectionResult usageInsightsByDataObject,
      UserInsightsHistoryResult insightsHistory, UsageInsightsCoverageResult usageInsightsCoverage,
      AccessControlConnectionResult accessControls, RoleAssignmentConnectionResult roleAssignments,
      PromiseDetailsConnectionResult availablePromises) {
    this.id = id;
    this.name = name;
    this.email = email;
    this.collibraUid = collibraUid;
    this.profilePicture = profilePicture;
    this.type = type;
    this.currentPermissions = currentPermissions;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.delegateTo = delegateTo;
    this.delegationStart = delegationStart;
    this.delegationEnd = delegationEnd;
    this.delegationActiveTo = delegationActiveTo;
    this.activeDelegations = activeDelegations;
    this.numberOfAccounts = numberOfAccounts;
    this.accounts = accounts;
    this.dataSources = dataSources;
    this.hasAccountInAllDataSources = hasAccountInAllDataSources;
    this.tags = tags;
    this.allTags = allTags;
    this.numberOfDistinctAccess = numberOfDistinctAccess;
    this.distinctAccess = distinctAccess;
    this.numberOfUsableDataObjects = numberOfUsableDataObjects;
    this.usableDataObjects = usableDataObjects;
    this.usageInsightsByAccessControl = usageInsightsByAccessControl;
    this.usageInsightsByDataObject = usageInsightsByDataObject;
    this.insightsHistory = insightsHistory;
    this.usageInsightsCoverage = usageInsightsCoverage;
    this.accessControls = accessControls;
    this.roleAssignments = roleAssignments;
    this.availablePromises = availablePromises;
  }

  /**
   * The unique identifier for the user.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The display name for the user.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The email address for the user. This will be used to match new accounts. If the email address matches, the new accounts will be automatically added to the user.
   */
  public String getEmail() {
    return email;
  }

  public void setEmail(String email) {
    this.email = email;
  }

  /**
   * Deprecated: use accounts field filtered by the Collibra data source instead.
   */
  public String getCollibraUid() {
    return collibraUid;
  }

  public void setCollibraUid(String collibraUid) {
    this.collibraUid = collibraUid;
  }

  public String getProfilePicture() {
    return profilePicture;
  }

  public void setProfilePicture(String profilePicture) {
    this.profilePicture = profilePicture;
  }

  /**
   * Whether this user is a human user, a machine user (service account), or an internal DGC system account. System users are excluded from user lists and search by default.
   */
  public UserType getType() {
    return type;
  }

  public void setType(UserType type) {
    this.type = type;
  }

  public List<ApplicationPermission> getCurrentPermissions() {
    return currentPermissions;
  }

  public void setCurrentPermissions(List<ApplicationPermission> currentPermissions) {
    this.currentPermissions = currentPermissions;
  }

  /**
   * The time at which this user object was first created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * The time at which this user object was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  public User getDelegateTo() {
    return delegateTo;
  }

  public void setDelegateTo(User delegateTo) {
    this.delegateTo = delegateTo;
  }

  public Instant getDelegationStart() {
    return delegationStart;
  }

  public void setDelegationStart(Instant delegationStart) {
    this.delegationStart = delegationStart;
  }

  public Instant getDelegationEnd() {
    return delegationEnd;
  }

  public void setDelegationEnd(Instant delegationEnd) {
    this.delegationEnd = delegationEnd;
  }

  public User getDelegationActiveTo() {
    return delegationActiveTo;
  }

  public void setDelegationActiveTo(User delegationActiveTo) {
    this.delegationActiveTo = delegationActiveTo;
  }

  public List<User> getActiveDelegations() {
    return activeDelegations;
  }

  public void setActiveDelegations(List<User> activeDelegations) {
    this.activeDelegations = activeDelegations;
  }

  /**
   * The number of accounts this user has.
   */
  public Count getNumberOfAccounts() {
    return numberOfAccounts;
  }

  public void setNumberOfAccounts(Count numberOfAccounts) {
    this.numberOfAccounts = numberOfAccounts;
  }

  /**
   * List the accounts this user has in the different data sources.
   */
  public AccountConnectionResult getAccounts() {
    return accounts;
  }

  public void setAccounts(AccountConnectionResult accounts) {
    this.accounts = accounts;
  }

  /**
   * List the data sources in which this user has an account.
   */
  public DataSourceConnectionResult getDataSources() {
    return dataSources;
  }

  public void setDataSources(DataSourceConnectionResult dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * Whether this user holds an account in every data source selected by the filter. True when the filter selects no data source.
   */
  public Boolean getHasAccountInAllDataSources() {
    return hasAccountInAllDataSources;
  }

  public void setHasAccountInAllDataSources(Boolean hasAccountInAllDataSources) {
    this.hasAccountInAllDataSources = hasAccountInAllDataSources;
  }

  /**
   * List the tags that are directly assigned to the user.
   */
  public TagConnectionResult getTags() {
    return tags;
  }

  public void setTags(TagConnectionResult tags) {
    this.tags = tags;
  }

  /**
   * List the tags that are assigned to the user or any of the groups the user is in.
   */
  public TagConnectionResult getAllTags() {
    return allTags;
  }

  public void setAllTags(TagConnectionResult allTags) {
    this.allTags = allTags;
  }

  /**
   * Returns the number of data objects that this user has access to.
   */
  public CountResult getNumberOfDistinctAccess() {
    return numberOfDistinctAccess;
  }

  public void setNumberOfDistinctAccess(CountResult numberOfDistinctAccess) {
    this.numberOfDistinctAccess = numberOfDistinctAccess;
  }

  /**
   * List the data objects that this user has access to, together with the permissions the user has on these data objects. Access acquired only through deleted/inactive access controls, or through access controls whose type is not Grant, GrantVariation or Group, is not returned.
   */
  public GroupedUserAccessReturnItemConnectionResult getDistinctAccess() {
    return distinctAccess;
  }

  public void setDistinctAccess(GroupedUserAccessReturnItemConnectionResult distinctAccess) {
    this.distinctAccess = distinctAccess;
  }

  /**
   * Returns the number of usable data objects that this user has access to. Uses the same definition of usable access as the Insights access metric, evaluated on the live graph.
   */
  public CountResult getNumberOfUsableDataObjects() {
    return numberOfUsableDataObjects;
  }

  public void setNumberOfUsableDataObjects(CountResult numberOfUsableDataObjects) {
    this.numberOfUsableDataObjects = numberOfUsableDataObjects;
  }

  /**
   * List the usable data objects that this user has access to: objects whose type the data source marks as usable, reached directly or by inheriting a grant on a parent. Reflects the live graph, so it can differ briefly from the Insights access metric, which is calculated periodically.
   */
  public UsableAccessItemConnectionResult getUsableDataObjects() {
    return usableDataObjects;
  }

  public void setUsableDataObjects(UsableAccessItemConnectionResult usableDataObjects) {
    this.usableDataObjects = usableDataObjects;
  }

  public DataUsageConnectionResult getUsageInsightsByAccessControl() {
    return usageInsightsByAccessControl;
  }

  public void setUsageInsightsByAccessControl(
      DataUsageConnectionResult usageInsightsByAccessControl) {
    this.usageInsightsByAccessControl = usageInsightsByAccessControl;
  }

  public DataUsageConnectionResult getUsageInsightsByDataObject() {
    return usageInsightsByDataObject;
  }

  public void setUsageInsightsByDataObject(DataUsageConnectionResult usageInsightsByDataObject) {
    this.usageInsightsByDataObject = usageInsightsByDataObject;
  }

  /**
   * The insights of this user on earlier days. Up to 90 points, so request it for the rows on screen.
   */
  public UserInsightsHistoryResult getInsightsHistory() {
    return insightsHistory;
  }

  public void setInsightsHistory(UserInsightsHistoryResult insightsHistory) {
    this.insightsHistory = insightsHistory;
  }

  /**
   * How the hits in the usage window split between objects usageInsightsByDataObject can list and objects it cannot, such as row access policies. Only the dataSourceId filter applies; search narrows the table, not the coverage.
   */
  public UsageInsightsCoverageResult getUsageInsightsCoverage() {
    return usageInsightsCoverage;
  }

  public void setUsageInsightsCoverage(UsageInsightsCoverageResult usageInsightsCoverage) {
    this.usageInsightsCoverage = usageInsightsCoverage;
  }

  /**
   * List the access controls that this user is a beneficiary of.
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

  public PromiseDetailsConnectionResult getAvailablePromises() {
    return availablePromises;
  }

  public void setAvailablePromises(PromiseDetailsConnectionResult availablePromises) {
    this.availablePromises = availablePromises;
  }

  @Override
  public String toString() {
    return "User{id='" + id + "', name='" + name + "', email='" + email + "', collibraUid='" + collibraUid + "', profilePicture='" + profilePicture + "', type='" + type + "', currentPermissions='" + currentPermissions + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', delegateTo='" + delegateTo + "', delegationStart='" + delegationStart + "', delegationEnd='" + delegationEnd + "', delegationActiveTo='" + delegationActiveTo + "', activeDelegations='" + activeDelegations + "', numberOfAccounts='" + numberOfAccounts + "', accounts='" + accounts + "', dataSources='" + dataSources + "', hasAccountInAllDataSources='" + hasAccountInAllDataSources + "', tags='" + tags + "', allTags='" + allTags + "', numberOfDistinctAccess='" + numberOfDistinctAccess + "', distinctAccess='" + distinctAccess + "', numberOfUsableDataObjects='" + numberOfUsableDataObjects + "', usableDataObjects='" + usableDataObjects + "', usageInsightsByAccessControl='" + usageInsightsByAccessControl + "', usageInsightsByDataObject='" + usageInsightsByDataObject + "', insightsHistory='" + insightsHistory + "', usageInsightsCoverage='" + usageInsightsCoverage + "', accessControls='" + accessControls + "', roleAssignments='" + roleAssignments + "', availablePromises='" + availablePromises + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    User that = (User) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(email, that.email) &&
        Objects.equals(collibraUid, that.collibraUid) &&
        Objects.equals(profilePicture, that.profilePicture) &&
        Objects.equals(type, that.type) &&
        Objects.equals(currentPermissions, that.currentPermissions) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(delegateTo, that.delegateTo) &&
        Objects.equals(delegationStart, that.delegationStart) &&
        Objects.equals(delegationEnd, that.delegationEnd) &&
        Objects.equals(delegationActiveTo, that.delegationActiveTo) &&
        Objects.equals(activeDelegations, that.activeDelegations) &&
        Objects.equals(numberOfAccounts, that.numberOfAccounts) &&
        Objects.equals(accounts, that.accounts) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(hasAccountInAllDataSources, that.hasAccountInAllDataSources) &&
        Objects.equals(tags, that.tags) &&
        Objects.equals(allTags, that.allTags) &&
        Objects.equals(numberOfDistinctAccess, that.numberOfDistinctAccess) &&
        Objects.equals(distinctAccess, that.distinctAccess) &&
        Objects.equals(numberOfUsableDataObjects, that.numberOfUsableDataObjects) &&
        Objects.equals(usableDataObjects, that.usableDataObjects) &&
        Objects.equals(usageInsightsByAccessControl, that.usageInsightsByAccessControl) &&
        Objects.equals(usageInsightsByDataObject, that.usageInsightsByDataObject) &&
        Objects.equals(insightsHistory, that.insightsHistory) &&
        Objects.equals(usageInsightsCoverage, that.usageInsightsCoverage) &&
        Objects.equals(accessControls, that.accessControls) &&
        Objects.equals(roleAssignments, that.roleAssignments) &&
        Objects.equals(availablePromises, that.availablePromises);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, email, collibraUid, profilePicture, type, currentPermissions, createdAt, modifiedAt, delegateTo, delegationStart, delegationEnd, delegationActiveTo, activeDelegations, numberOfAccounts, accounts, dataSources, hasAccountInAllDataSources, tags, allTags, numberOfDistinctAccess, distinctAccess, numberOfUsableDataObjects, usableDataObjects, usageInsightsByAccessControl, usageInsightsByDataObject, insightsHistory, usageInsightsCoverage, accessControls, roleAssignments, availablePromises);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The unique identifier for the user.
     */
    private String id;

    /**
     * The display name for the user.
     */
    private String name;

    /**
     * The email address for the user. This will be used to match new accounts. If the email address matches, the new accounts will be automatically added to the user.
     */
    private String email;

    /**
     * Deprecated: use accounts field filtered by the Collibra data source instead.
     */
    private String collibraUid;

    private String profilePicture;

    /**
     * Whether this user is a human user, a machine user (service account), or an internal DGC system account. System users are excluded from user lists and search by default.
     */
    private UserType type;

    private List<ApplicationPermission> currentPermissions;

    /**
     * The time at which this user object was first created.
     */
    private Instant createdAt;

    /**
     * The time at which this user object was last modified.
     */
    private Instant modifiedAt;

    private User delegateTo;

    private Instant delegationStart;

    private Instant delegationEnd;

    private User delegationActiveTo;

    private List<User> activeDelegations;

    /**
     * The number of accounts this user has.
     */
    private Count numberOfAccounts;

    /**
     * List the accounts this user has in the different data sources.
     */
    private AccountConnectionResult accounts;

    /**
     * List the data sources in which this user has an account.
     */
    private DataSourceConnectionResult dataSources;

    /**
     * Whether this user holds an account in every data source selected by the filter. True when the filter selects no data source.
     */
    private Boolean hasAccountInAllDataSources;

    /**
     * List the tags that are directly assigned to the user.
     */
    private TagConnectionResult tags;

    /**
     * List the tags that are assigned to the user or any of the groups the user is in.
     */
    private TagConnectionResult allTags;

    /**
     * Returns the number of data objects that this user has access to.
     */
    private CountResult numberOfDistinctAccess;

    /**
     * List the data objects that this user has access to, together with the permissions the user has on these data objects. Access acquired only through deleted/inactive access controls, or through access controls whose type is not Grant, GrantVariation or Group, is not returned.
     */
    private GroupedUserAccessReturnItemConnectionResult distinctAccess;

    /**
     * Returns the number of usable data objects that this user has access to. Uses the same definition of usable access as the Insights access metric, evaluated on the live graph.
     */
    private CountResult numberOfUsableDataObjects;

    /**
     * List the usable data objects that this user has access to: objects whose type the data source marks as usable, reached directly or by inheriting a grant on a parent. Reflects the live graph, so it can differ briefly from the Insights access metric, which is calculated periodically.
     */
    private UsableAccessItemConnectionResult usableDataObjects;

    private DataUsageConnectionResult usageInsightsByAccessControl;

    private DataUsageConnectionResult usageInsightsByDataObject;

    /**
     * The insights of this user on earlier days. Up to 90 points, so request it for the rows on screen.
     */
    private UserInsightsHistoryResult insightsHistory;

    /**
     * How the hits in the usage window split between objects usageInsightsByDataObject can list and objects it cannot, such as row access policies. Only the dataSourceId filter applies; search narrows the table, not the coverage.
     */
    private UsageInsightsCoverageResult usageInsightsCoverage;

    /**
     * List the access controls that this user is a beneficiary of.
     */
    private AccessControlConnectionResult accessControls;

    private RoleAssignmentConnectionResult roleAssignments;

    private PromiseDetailsConnectionResult availablePromises;

    public User build() {
      User result = new User();
      result.id = this.id;
      result.name = this.name;
      result.email = this.email;
      result.collibraUid = this.collibraUid;
      result.profilePicture = this.profilePicture;
      result.type = this.type;
      result.currentPermissions = this.currentPermissions;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.delegateTo = this.delegateTo;
      result.delegationStart = this.delegationStart;
      result.delegationEnd = this.delegationEnd;
      result.delegationActiveTo = this.delegationActiveTo;
      result.activeDelegations = this.activeDelegations;
      result.numberOfAccounts = this.numberOfAccounts;
      result.accounts = this.accounts;
      result.dataSources = this.dataSources;
      result.hasAccountInAllDataSources = this.hasAccountInAllDataSources;
      result.tags = this.tags;
      result.allTags = this.allTags;
      result.numberOfDistinctAccess = this.numberOfDistinctAccess;
      result.distinctAccess = this.distinctAccess;
      result.numberOfUsableDataObjects = this.numberOfUsableDataObjects;
      result.usableDataObjects = this.usableDataObjects;
      result.usageInsightsByAccessControl = this.usageInsightsByAccessControl;
      result.usageInsightsByDataObject = this.usageInsightsByDataObject;
      result.insightsHistory = this.insightsHistory;
      result.usageInsightsCoverage = this.usageInsightsCoverage;
      result.accessControls = this.accessControls;
      result.roleAssignments = this.roleAssignments;
      result.availablePromises = this.availablePromises;
      return result;
    }

    /**
     * The unique identifier for the user.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The display name for the user.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The email address for the user. This will be used to match new accounts. If the email address matches, the new accounts will be automatically added to the user.
     */
    public Builder email(String email) {
      this.email = email;
      return this;
    }

    /**
     * Deprecated: use accounts field filtered by the Collibra data source instead.
     */
    public Builder collibraUid(String collibraUid) {
      this.collibraUid = collibraUid;
      return this;
    }

    public Builder profilePicture(String profilePicture) {
      this.profilePicture = profilePicture;
      return this;
    }

    /**
     * Whether this user is a human user, a machine user (service account), or an internal DGC system account. System users are excluded from user lists and search by default.
     */
    public Builder type(UserType type) {
      this.type = type;
      return this;
    }

    public Builder currentPermissions(List<ApplicationPermission> currentPermissions) {
      this.currentPermissions = currentPermissions;
      return this;
    }

    /**
     * The time at which this user object was first created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * The time at which this user object was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    public Builder delegateTo(User delegateTo) {
      this.delegateTo = delegateTo;
      return this;
    }

    public Builder delegationStart(Instant delegationStart) {
      this.delegationStart = delegationStart;
      return this;
    }

    public Builder delegationEnd(Instant delegationEnd) {
      this.delegationEnd = delegationEnd;
      return this;
    }

    public Builder delegationActiveTo(User delegationActiveTo) {
      this.delegationActiveTo = delegationActiveTo;
      return this;
    }

    public Builder activeDelegations(List<User> activeDelegations) {
      this.activeDelegations = activeDelegations;
      return this;
    }

    /**
     * The number of accounts this user has.
     */
    public Builder numberOfAccounts(Count numberOfAccounts) {
      this.numberOfAccounts = numberOfAccounts;
      return this;
    }

    /**
     * List the accounts this user has in the different data sources.
     */
    public Builder accounts(AccountConnectionResult accounts) {
      this.accounts = accounts;
      return this;
    }

    /**
     * List the data sources in which this user has an account.
     */
    public Builder dataSources(DataSourceConnectionResult dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * Whether this user holds an account in every data source selected by the filter. True when the filter selects no data source.
     */
    public Builder hasAccountInAllDataSources(Boolean hasAccountInAllDataSources) {
      this.hasAccountInAllDataSources = hasAccountInAllDataSources;
      return this;
    }

    /**
     * List the tags that are directly assigned to the user.
     */
    public Builder tags(TagConnectionResult tags) {
      this.tags = tags;
      return this;
    }

    /**
     * List the tags that are assigned to the user or any of the groups the user is in.
     */
    public Builder allTags(TagConnectionResult allTags) {
      this.allTags = allTags;
      return this;
    }

    /**
     * Returns the number of data objects that this user has access to.
     */
    public Builder numberOfDistinctAccess(CountResult numberOfDistinctAccess) {
      this.numberOfDistinctAccess = numberOfDistinctAccess;
      return this;
    }

    /**
     * List the data objects that this user has access to, together with the permissions the user has on these data objects. Access acquired only through deleted/inactive access controls, or through access controls whose type is not Grant, GrantVariation or Group, is not returned.
     */
    public Builder distinctAccess(GroupedUserAccessReturnItemConnectionResult distinctAccess) {
      this.distinctAccess = distinctAccess;
      return this;
    }

    /**
     * Returns the number of usable data objects that this user has access to. Uses the same definition of usable access as the Insights access metric, evaluated on the live graph.
     */
    public Builder numberOfUsableDataObjects(CountResult numberOfUsableDataObjects) {
      this.numberOfUsableDataObjects = numberOfUsableDataObjects;
      return this;
    }

    /**
     * List the usable data objects that this user has access to: objects whose type the data source marks as usable, reached directly or by inheriting a grant on a parent. Reflects the live graph, so it can differ briefly from the Insights access metric, which is calculated periodically.
     */
    public Builder usableDataObjects(UsableAccessItemConnectionResult usableDataObjects) {
      this.usableDataObjects = usableDataObjects;
      return this;
    }

    public Builder usageInsightsByAccessControl(
        DataUsageConnectionResult usageInsightsByAccessControl) {
      this.usageInsightsByAccessControl = usageInsightsByAccessControl;
      return this;
    }

    public Builder usageInsightsByDataObject(DataUsageConnectionResult usageInsightsByDataObject) {
      this.usageInsightsByDataObject = usageInsightsByDataObject;
      return this;
    }

    /**
     * The insights of this user on earlier days. Up to 90 points, so request it for the rows on screen.
     */
    public Builder insightsHistory(UserInsightsHistoryResult insightsHistory) {
      this.insightsHistory = insightsHistory;
      return this;
    }

    /**
     * How the hits in the usage window split between objects usageInsightsByDataObject can list and objects it cannot, such as row access policies. Only the dataSourceId filter applies; search narrows the table, not the coverage.
     */
    public Builder usageInsightsCoverage(UsageInsightsCoverageResult usageInsightsCoverage) {
      this.usageInsightsCoverage = usageInsightsCoverage;
      return this;
    }

    /**
     * List the access controls that this user is a beneficiary of.
     */
    public Builder accessControls(AccessControlConnectionResult accessControls) {
      this.accessControls = accessControls;
      return this;
    }

    public Builder roleAssignments(RoleAssignmentConnectionResult roleAssignments) {
      this.roleAssignments = roleAssignments;
      return this;
    }

    public Builder availablePromises(PromiseDetailsConnectionResult availablePromises) {
      this.availablePromises = availablePromises;
      return this;
    }
  }
}
