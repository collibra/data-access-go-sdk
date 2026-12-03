package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represents an access request object in the system.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessRequest implements AccessRequestResult {
  /**
   * Unique identifier of the access request.
   */
  private String id;

  /**
   * Timestamp when the access request was created.
   */
  private Instant createdAt;

  /**
   * The user that created the access request.
   */
  private User createdBy;

  /**
   * Timestamp when the access request was last modified.
   */
  private Instant modifiedAt;

  /**
   * If closed, this is the date the access request was closed.
   */
  private Instant closedAt;

  private List<ApplicationPermission> currentPermissions;

  /**
   * The display name for the access request.
   */
  private String name;

  /**
   * The description of the access request.
   */
  private String description;

  /**
   * The current status of the access request.
   */
  private AccessRequestStatus status;

  /**
   * The outcome of the access request.
   */
  private AccessRequestOutcome outcome;

  /**
   * The list of status steps the access requests needs to go through.
   */
  private List<AccessRequestStatus> processingSteps;

  /**
   * The expiration time that was requested.
   */
  private Instant implementationExpiresAt;

  /**
   * If true, any expiration can be set by the implementer to satisfy the request.
   */
  private boolean anyExpirationAllowed;

  /**
   * The list of assignees for implementing the access request.
   */
  private List<AccessRequestAssigneeIdentity> implementationAssignees;

  /**
   * The list of items that the requester is access to.
   */
  private AccessRequestWhatItemConnectionResult whatList;

  private DataSource availableInDataSource;

  /**
   * The list of users for which the access is requested (beneficiaries).
   */
  private UserConnectionResult userList;

  /**
   * The unpacked list of users for which the access is requested.
   */
  private UserConnectionResult unpackedUserList;

  /**
   * The list of access controls for which the access is requested.
   */
  private AccessControlConnectionResult accessControlList;

  private AccessControlMatchConnectionResult matchingAccessControls;

  private List<AccessControlMatchSideEffect> sideEffects;

  /**
   * Fetch the outcome for the given WHAT item and WHO item. This answers the question if a specific entity in the WHO list already has access to the given WHAT item or not.
   */
  private AccessRequestOutcome calculateIndividualOutcome;

  private AccessRequestStepResultConnectionResult processingStepResult;

  private String workflowInstanceId;

  /**
   * The Collibra Catalog Asset that originated this access request.
   */
  private CatalogAsset catalogAsset;

  /**
   * The list of actions performed on this access request for audit purposes. For now only supports Approval actions.
   */
  private AccessRequestActionConnectionResult actions;

  public AccessRequest() {
  }

  public AccessRequest(String id, Instant createdAt, User createdBy, Instant modifiedAt,
      Instant closedAt, List<ApplicationPermission> currentPermissions, String name,
      String description, AccessRequestStatus status, AccessRequestOutcome outcome,
      List<AccessRequestStatus> processingSteps, Instant implementationExpiresAt,
      boolean anyExpirationAllowed, List<AccessRequestAssigneeIdentity> implementationAssignees,
      AccessRequestWhatItemConnectionResult whatList, DataSource availableInDataSource,
      UserConnectionResult userList, UserConnectionResult unpackedUserList,
      AccessControlConnectionResult accessControlList,
      AccessControlMatchConnectionResult matchingAccessControls,
      List<AccessControlMatchSideEffect> sideEffects,
      AccessRequestOutcome calculateIndividualOutcome,
      AccessRequestStepResultConnectionResult processingStepResult, String workflowInstanceId,
      CatalogAsset catalogAsset, AccessRequestActionConnectionResult actions) {
    this.id = id;
    this.createdAt = createdAt;
    this.createdBy = createdBy;
    this.modifiedAt = modifiedAt;
    this.closedAt = closedAt;
    this.currentPermissions = currentPermissions;
    this.name = name;
    this.description = description;
    this.status = status;
    this.outcome = outcome;
    this.processingSteps = processingSteps;
    this.implementationExpiresAt = implementationExpiresAt;
    this.anyExpirationAllowed = anyExpirationAllowed;
    this.implementationAssignees = implementationAssignees;
    this.whatList = whatList;
    this.availableInDataSource = availableInDataSource;
    this.userList = userList;
    this.unpackedUserList = unpackedUserList;
    this.accessControlList = accessControlList;
    this.matchingAccessControls = matchingAccessControls;
    this.sideEffects = sideEffects;
    this.calculateIndividualOutcome = calculateIndividualOutcome;
    this.processingStepResult = processingStepResult;
    this.workflowInstanceId = workflowInstanceId;
    this.catalogAsset = catalogAsset;
    this.actions = actions;
  }

  /**
   * Unique identifier of the access request.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Timestamp when the access request was created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * The user that created the access request.
   */
  public User getCreatedBy() {
    return createdBy;
  }

  public void setCreatedBy(User createdBy) {
    this.createdBy = createdBy;
  }

  /**
   * Timestamp when the access request was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  /**
   * If closed, this is the date the access request was closed.
   */
  public Instant getClosedAt() {
    return closedAt;
  }

  public void setClosedAt(Instant closedAt) {
    this.closedAt = closedAt;
  }

  public List<ApplicationPermission> getCurrentPermissions() {
    return currentPermissions;
  }

  public void setCurrentPermissions(List<ApplicationPermission> currentPermissions) {
    this.currentPermissions = currentPermissions;
  }

  /**
   * The display name for the access request.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The description of the access request.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * The current status of the access request.
   */
  public AccessRequestStatus getStatus() {
    return status;
  }

  public void setStatus(AccessRequestStatus status) {
    this.status = status;
  }

  /**
   * The outcome of the access request.
   */
  public AccessRequestOutcome getOutcome() {
    return outcome;
  }

  public void setOutcome(AccessRequestOutcome outcome) {
    this.outcome = outcome;
  }

  /**
   * The list of status steps the access requests needs to go through.
   */
  public List<AccessRequestStatus> getProcessingSteps() {
    return processingSteps;
  }

  public void setProcessingSteps(List<AccessRequestStatus> processingSteps) {
    this.processingSteps = processingSteps;
  }

  /**
   * The expiration time that was requested.
   */
  public Instant getImplementationExpiresAt() {
    return implementationExpiresAt;
  }

  public void setImplementationExpiresAt(Instant implementationExpiresAt) {
    this.implementationExpiresAt = implementationExpiresAt;
  }

  /**
   * If true, any expiration can be set by the implementer to satisfy the request.
   */
  public boolean getAnyExpirationAllowed() {
    return anyExpirationAllowed;
  }

  public void setAnyExpirationAllowed(boolean anyExpirationAllowed) {
    this.anyExpirationAllowed = anyExpirationAllowed;
  }

  /**
   * The list of assignees for implementing the access request.
   */
  public List<AccessRequestAssigneeIdentity> getImplementationAssignees() {
    return implementationAssignees;
  }

  public void setImplementationAssignees(
      List<AccessRequestAssigneeIdentity> implementationAssignees) {
    this.implementationAssignees = implementationAssignees;
  }

  /**
   * The list of items that the requester is access to.
   */
  public AccessRequestWhatItemConnectionResult getWhatList() {
    return whatList;
  }

  public void setWhatList(AccessRequestWhatItemConnectionResult whatList) {
    this.whatList = whatList;
  }

  public DataSource getAvailableInDataSource() {
    return availableInDataSource;
  }

  public void setAvailableInDataSource(DataSource availableInDataSource) {
    this.availableInDataSource = availableInDataSource;
  }

  /**
   * The list of users for which the access is requested (beneficiaries).
   */
  public UserConnectionResult getUserList() {
    return userList;
  }

  public void setUserList(UserConnectionResult userList) {
    this.userList = userList;
  }

  /**
   * The unpacked list of users for which the access is requested.
   */
  public UserConnectionResult getUnpackedUserList() {
    return unpackedUserList;
  }

  public void setUnpackedUserList(UserConnectionResult unpackedUserList) {
    this.unpackedUserList = unpackedUserList;
  }

  /**
   * The list of access controls for which the access is requested.
   */
  public AccessControlConnectionResult getAccessControlList() {
    return accessControlList;
  }

  public void setAccessControlList(AccessControlConnectionResult accessControlList) {
    this.accessControlList = accessControlList;
  }

  public AccessControlMatchConnectionResult getMatchingAccessControls() {
    return matchingAccessControls;
  }

  public void setMatchingAccessControls(AccessControlMatchConnectionResult matchingAccessControls) {
    this.matchingAccessControls = matchingAccessControls;
  }

  public List<AccessControlMatchSideEffect> getSideEffects() {
    return sideEffects;
  }

  public void setSideEffects(List<AccessControlMatchSideEffect> sideEffects) {
    this.sideEffects = sideEffects;
  }

  /**
   * Fetch the outcome for the given WHAT item and WHO item. This answers the question if a specific entity in the WHO list already has access to the given WHAT item or not.
   */
  public AccessRequestOutcome getCalculateIndividualOutcome() {
    return calculateIndividualOutcome;
  }

  public void setCalculateIndividualOutcome(AccessRequestOutcome calculateIndividualOutcome) {
    this.calculateIndividualOutcome = calculateIndividualOutcome;
  }

  public AccessRequestStepResultConnectionResult getProcessingStepResult() {
    return processingStepResult;
  }

  public void setProcessingStepResult(
      AccessRequestStepResultConnectionResult processingStepResult) {
    this.processingStepResult = processingStepResult;
  }

  public String getWorkflowInstanceId() {
    return workflowInstanceId;
  }

  public void setWorkflowInstanceId(String workflowInstanceId) {
    this.workflowInstanceId = workflowInstanceId;
  }

  /**
   * The Collibra Catalog Asset that originated this access request.
   */
  public CatalogAsset getCatalogAsset() {
    return catalogAsset;
  }

  public void setCatalogAsset(CatalogAsset catalogAsset) {
    this.catalogAsset = catalogAsset;
  }

  /**
   * The list of actions performed on this access request for audit purposes. For now only supports Approval actions.
   */
  public AccessRequestActionConnectionResult getActions() {
    return actions;
  }

  public void setActions(AccessRequestActionConnectionResult actions) {
    this.actions = actions;
  }

  @Override
  public String toString() {
    return "AccessRequest{id='" + id + "', createdAt='" + createdAt + "', createdBy='" + createdBy + "', modifiedAt='" + modifiedAt + "', closedAt='" + closedAt + "', currentPermissions='" + currentPermissions + "', name='" + name + "', description='" + description + "', status='" + status + "', outcome='" + outcome + "', processingSteps='" + processingSteps + "', implementationExpiresAt='" + implementationExpiresAt + "', anyExpirationAllowed='" + anyExpirationAllowed + "', implementationAssignees='" + implementationAssignees + "', whatList='" + whatList + "', availableInDataSource='" + availableInDataSource + "', userList='" + userList + "', unpackedUserList='" + unpackedUserList + "', accessControlList='" + accessControlList + "', matchingAccessControls='" + matchingAccessControls + "', sideEffects='" + sideEffects + "', calculateIndividualOutcome='" + calculateIndividualOutcome + "', processingStepResult='" + processingStepResult + "', workflowInstanceId='" + workflowInstanceId + "', catalogAsset='" + catalogAsset + "', actions='" + actions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequest that = (AccessRequest) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(createdBy, that.createdBy) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        Objects.equals(closedAt, that.closedAt) &&
        Objects.equals(currentPermissions, that.currentPermissions) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(status, that.status) &&
        Objects.equals(outcome, that.outcome) &&
        Objects.equals(processingSteps, that.processingSteps) &&
        Objects.equals(implementationExpiresAt, that.implementationExpiresAt) &&
        anyExpirationAllowed == that.anyExpirationAllowed &&
        Objects.equals(implementationAssignees, that.implementationAssignees) &&
        Objects.equals(whatList, that.whatList) &&
        Objects.equals(availableInDataSource, that.availableInDataSource) &&
        Objects.equals(userList, that.userList) &&
        Objects.equals(unpackedUserList, that.unpackedUserList) &&
        Objects.equals(accessControlList, that.accessControlList) &&
        Objects.equals(matchingAccessControls, that.matchingAccessControls) &&
        Objects.equals(sideEffects, that.sideEffects) &&
        Objects.equals(calculateIndividualOutcome, that.calculateIndividualOutcome) &&
        Objects.equals(processingStepResult, that.processingStepResult) &&
        Objects.equals(workflowInstanceId, that.workflowInstanceId) &&
        Objects.equals(catalogAsset, that.catalogAsset) &&
        Objects.equals(actions, that.actions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, createdAt, createdBy, modifiedAt, closedAt, currentPermissions, name, description, status, outcome, processingSteps, implementationExpiresAt, anyExpirationAllowed, implementationAssignees, whatList, availableInDataSource, userList, unpackedUserList, accessControlList, matchingAccessControls, sideEffects, calculateIndividualOutcome, processingStepResult, workflowInstanceId, catalogAsset, actions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Unique identifier of the access request.
     */
    private String id;

    /**
     * Timestamp when the access request was created.
     */
    private Instant createdAt;

    /**
     * The user that created the access request.
     */
    private User createdBy;

    /**
     * Timestamp when the access request was last modified.
     */
    private Instant modifiedAt;

    /**
     * If closed, this is the date the access request was closed.
     */
    private Instant closedAt;

    private List<ApplicationPermission> currentPermissions;

    /**
     * The display name for the access request.
     */
    private String name;

    /**
     * The description of the access request.
     */
    private String description;

    /**
     * The current status of the access request.
     */
    private AccessRequestStatus status;

    /**
     * The outcome of the access request.
     */
    private AccessRequestOutcome outcome;

    /**
     * The list of status steps the access requests needs to go through.
     */
    private List<AccessRequestStatus> processingSteps;

    /**
     * The expiration time that was requested.
     */
    private Instant implementationExpiresAt;

    /**
     * If true, any expiration can be set by the implementer to satisfy the request.
     */
    private boolean anyExpirationAllowed;

    /**
     * The list of assignees for implementing the access request.
     */
    private List<AccessRequestAssigneeIdentity> implementationAssignees;

    /**
     * The list of items that the requester is access to.
     */
    private AccessRequestWhatItemConnectionResult whatList;

    private DataSource availableInDataSource;

    /**
     * The list of users for which the access is requested (beneficiaries).
     */
    private UserConnectionResult userList;

    /**
     * The unpacked list of users for which the access is requested.
     */
    private UserConnectionResult unpackedUserList;

    /**
     * The list of access controls for which the access is requested.
     */
    private AccessControlConnectionResult accessControlList;

    private AccessControlMatchConnectionResult matchingAccessControls;

    private List<AccessControlMatchSideEffect> sideEffects;

    /**
     * Fetch the outcome for the given WHAT item and WHO item. This answers the question if a specific entity in the WHO list already has access to the given WHAT item or not.
     */
    private AccessRequestOutcome calculateIndividualOutcome;

    private AccessRequestStepResultConnectionResult processingStepResult;

    private String workflowInstanceId;

    /**
     * The Collibra Catalog Asset that originated this access request.
     */
    private CatalogAsset catalogAsset;

    /**
     * The list of actions performed on this access request for audit purposes. For now only supports Approval actions.
     */
    private AccessRequestActionConnectionResult actions;

    public AccessRequest build() {
      AccessRequest result = new AccessRequest();
      result.id = this.id;
      result.createdAt = this.createdAt;
      result.createdBy = this.createdBy;
      result.modifiedAt = this.modifiedAt;
      result.closedAt = this.closedAt;
      result.currentPermissions = this.currentPermissions;
      result.name = this.name;
      result.description = this.description;
      result.status = this.status;
      result.outcome = this.outcome;
      result.processingSteps = this.processingSteps;
      result.implementationExpiresAt = this.implementationExpiresAt;
      result.anyExpirationAllowed = this.anyExpirationAllowed;
      result.implementationAssignees = this.implementationAssignees;
      result.whatList = this.whatList;
      result.availableInDataSource = this.availableInDataSource;
      result.userList = this.userList;
      result.unpackedUserList = this.unpackedUserList;
      result.accessControlList = this.accessControlList;
      result.matchingAccessControls = this.matchingAccessControls;
      result.sideEffects = this.sideEffects;
      result.calculateIndividualOutcome = this.calculateIndividualOutcome;
      result.processingStepResult = this.processingStepResult;
      result.workflowInstanceId = this.workflowInstanceId;
      result.catalogAsset = this.catalogAsset;
      result.actions = this.actions;
      return result;
    }

    /**
     * Unique identifier of the access request.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Timestamp when the access request was created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * The user that created the access request.
     */
    public Builder createdBy(User createdBy) {
      this.createdBy = createdBy;
      return this;
    }

    /**
     * Timestamp when the access request was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    /**
     * If closed, this is the date the access request was closed.
     */
    public Builder closedAt(Instant closedAt) {
      this.closedAt = closedAt;
      return this;
    }

    public Builder currentPermissions(List<ApplicationPermission> currentPermissions) {
      this.currentPermissions = currentPermissions;
      return this;
    }

    /**
     * The display name for the access request.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The description of the access request.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * The current status of the access request.
     */
    public Builder status(AccessRequestStatus status) {
      this.status = status;
      return this;
    }

    /**
     * The outcome of the access request.
     */
    public Builder outcome(AccessRequestOutcome outcome) {
      this.outcome = outcome;
      return this;
    }

    /**
     * The list of status steps the access requests needs to go through.
     */
    public Builder processingSteps(List<AccessRequestStatus> processingSteps) {
      this.processingSteps = processingSteps;
      return this;
    }

    /**
     * The expiration time that was requested.
     */
    public Builder implementationExpiresAt(Instant implementationExpiresAt) {
      this.implementationExpiresAt = implementationExpiresAt;
      return this;
    }

    /**
     * If true, any expiration can be set by the implementer to satisfy the request.
     */
    public Builder anyExpirationAllowed(boolean anyExpirationAllowed) {
      this.anyExpirationAllowed = anyExpirationAllowed;
      return this;
    }

    /**
     * The list of assignees for implementing the access request.
     */
    public Builder implementationAssignees(
        List<AccessRequestAssigneeIdentity> implementationAssignees) {
      this.implementationAssignees = implementationAssignees;
      return this;
    }

    /**
     * The list of items that the requester is access to.
     */
    public Builder whatList(AccessRequestWhatItemConnectionResult whatList) {
      this.whatList = whatList;
      return this;
    }

    public Builder availableInDataSource(DataSource availableInDataSource) {
      this.availableInDataSource = availableInDataSource;
      return this;
    }

    /**
     * The list of users for which the access is requested (beneficiaries).
     */
    public Builder userList(UserConnectionResult userList) {
      this.userList = userList;
      return this;
    }

    /**
     * The unpacked list of users for which the access is requested.
     */
    public Builder unpackedUserList(UserConnectionResult unpackedUserList) {
      this.unpackedUserList = unpackedUserList;
      return this;
    }

    /**
     * The list of access controls for which the access is requested.
     */
    public Builder accessControlList(AccessControlConnectionResult accessControlList) {
      this.accessControlList = accessControlList;
      return this;
    }

    public Builder matchingAccessControls(
        AccessControlMatchConnectionResult matchingAccessControls) {
      this.matchingAccessControls = matchingAccessControls;
      return this;
    }

    public Builder sideEffects(List<AccessControlMatchSideEffect> sideEffects) {
      this.sideEffects = sideEffects;
      return this;
    }

    /**
     * Fetch the outcome for the given WHAT item and WHO item. This answers the question if a specific entity in the WHO list already has access to the given WHAT item or not.
     */
    public Builder calculateIndividualOutcome(AccessRequestOutcome calculateIndividualOutcome) {
      this.calculateIndividualOutcome = calculateIndividualOutcome;
      return this;
    }

    public Builder processingStepResult(
        AccessRequestStepResultConnectionResult processingStepResult) {
      this.processingStepResult = processingStepResult;
      return this;
    }

    public Builder workflowInstanceId(String workflowInstanceId) {
      this.workflowInstanceId = workflowInstanceId;
      return this;
    }

    /**
     * The Collibra Catalog Asset that originated this access request.
     */
    public Builder catalogAsset(CatalogAsset catalogAsset) {
      this.catalogAsset = catalogAsset;
      return this;
    }

    /**
     * The list of actions performed on this access request for audit purposes. For now only supports Approval actions.
     */
    public Builder actions(AccessRequestActionConnectionResult actions) {
      this.actions = actions;
      return this;
    }
  }
}
