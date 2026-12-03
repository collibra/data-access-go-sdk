package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a single audit log item for an access control.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessControlAuditLog implements AuditDiffItem {
  /**
   * ID of the access control that was changed.
   */
  private String id;

  /**
   * Link to the actual access control.
   */
  private AccessControlResult accessControl;

  /**
   * The latest (non-deleted) revision of the access control.
   */
  private AccessControlRevision accessControlLastRevision;

  /**
   * The sync status of this audit item. It indicates if this changes has already been synced to the underlying system or not.
   */
  private SyncStatus syncStatus;

  /**
   * The name of the access control at this point in time.
   */
  private String name;

  /**
   * Whether the access control was internal or external at this point in time.
   */
  private boolean external;

  /**
   * The action of the access control at this point in time.
   */
  private AccessControlAction action;

  /**
   * Represents a change to the name of the access control.
   */
  private ModifiedString modifiedName;

  /**
   * Represents a change to the naming hint of the access control.
   */
  private ModifiedString modifiedNamingHint;

  /**
   * Represents a change to the state of the access control.
   */
  private ModifiedAccessControlState modifiedState;

  /**
   * Represents a change to the description of the access control.
   */
  private ModifiedString modifiedDescription;

  /**
   * Represents a change to the policy rule of the access control.
   */
  private ModifiedString modifiedPolicyRule;

  /**
   * Represents a change to the external/internal state of the access control.
   */
  private ModifiedBoolean modifiedExternal;

  /**
   * Represents a change to the WHO ABAC rules of the access control.
   */
  private ModifiedWhoAbacRules modifiedWhoAbacRules;

  /**
   * Represents a change to the WHAT ABAC rules of the access control.
   */
  private ModifiedWhatAbacRules modifiedWhatAbacRules;

  /**
   * Represents a change to the filter criteria of the access control.
   */
  private ModifiedFilterCriteria modifiedFilterCriteria;

  /**
   * Represents a change to the completeness of the access control.
   */
  private ModifiedBoolean modifiedComplete;

  /**
   * Represents a change to the WHO list of the access control.
   */
  private AuditDiffLogConnectionResult modifiedWhoList;

  /**
   * Represents a change to the WHAT list of the access control.
   */
  private AuditDiffLogConnectionResult modifiedWhatList;

  /**
   * Represents a change to the WHAT access control list of the access control.
   */
  private AuditDiffLogConnectionResult modifiedWhatAccessControlsList;

  /**
   * Represents a change to the data sources list of the access control.
   */
  private AuditDiffLogConnectionResult modifiedDataSourceList;

  /**
   * Represents a change to the scope/source list of the access control.
   */
  private AuditDiffLogConnectionResult modifiedScopeList;

  public AccessControlAuditLog() {
  }

  public AccessControlAuditLog(String id, AccessControlResult accessControl,
      AccessControlRevision accessControlLastRevision, SyncStatus syncStatus, String name,
      boolean external, AccessControlAction action, ModifiedString modifiedName,
      ModifiedString modifiedNamingHint, ModifiedAccessControlState modifiedState,
      ModifiedString modifiedDescription, ModifiedString modifiedPolicyRule,
      ModifiedBoolean modifiedExternal, ModifiedWhoAbacRules modifiedWhoAbacRules,
      ModifiedWhatAbacRules modifiedWhatAbacRules, ModifiedFilterCriteria modifiedFilterCriteria,
      ModifiedBoolean modifiedComplete, AuditDiffLogConnectionResult modifiedWhoList,
      AuditDiffLogConnectionResult modifiedWhatList,
      AuditDiffLogConnectionResult modifiedWhatAccessControlsList,
      AuditDiffLogConnectionResult modifiedDataSourceList,
      AuditDiffLogConnectionResult modifiedScopeList) {
    this.id = id;
    this.accessControl = accessControl;
    this.accessControlLastRevision = accessControlLastRevision;
    this.syncStatus = syncStatus;
    this.name = name;
    this.external = external;
    this.action = action;
    this.modifiedName = modifiedName;
    this.modifiedNamingHint = modifiedNamingHint;
    this.modifiedState = modifiedState;
    this.modifiedDescription = modifiedDescription;
    this.modifiedPolicyRule = modifiedPolicyRule;
    this.modifiedExternal = modifiedExternal;
    this.modifiedWhoAbacRules = modifiedWhoAbacRules;
    this.modifiedWhatAbacRules = modifiedWhatAbacRules;
    this.modifiedFilterCriteria = modifiedFilterCriteria;
    this.modifiedComplete = modifiedComplete;
    this.modifiedWhoList = modifiedWhoList;
    this.modifiedWhatList = modifiedWhatList;
    this.modifiedWhatAccessControlsList = modifiedWhatAccessControlsList;
    this.modifiedDataSourceList = modifiedDataSourceList;
    this.modifiedScopeList = modifiedScopeList;
  }

  /**
   * ID of the access control that was changed.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * Link to the actual access control.
   */
  public AccessControlResult getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControlResult accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The latest (non-deleted) revision of the access control.
   */
  public AccessControlRevision getAccessControlLastRevision() {
    return accessControlLastRevision;
  }

  public void setAccessControlLastRevision(AccessControlRevision accessControlLastRevision) {
    this.accessControlLastRevision = accessControlLastRevision;
  }

  /**
   * The sync status of this audit item. It indicates if this changes has already been synced to the underlying system or not.
   */
  public SyncStatus getSyncStatus() {
    return syncStatus;
  }

  public void setSyncStatus(SyncStatus syncStatus) {
    this.syncStatus = syncStatus;
  }

  /**
   * The name of the access control at this point in time.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * Whether the access control was internal or external at this point in time.
   */
  public boolean getExternal() {
    return external;
  }

  public void setExternal(boolean external) {
    this.external = external;
  }

  /**
   * The action of the access control at this point in time.
   */
  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  /**
   * Represents a change to the name of the access control.
   */
  public ModifiedString getModifiedName() {
    return modifiedName;
  }

  public void setModifiedName(ModifiedString modifiedName) {
    this.modifiedName = modifiedName;
  }

  /**
   * Represents a change to the naming hint of the access control.
   */
  public ModifiedString getModifiedNamingHint() {
    return modifiedNamingHint;
  }

  public void setModifiedNamingHint(ModifiedString modifiedNamingHint) {
    this.modifiedNamingHint = modifiedNamingHint;
  }

  /**
   * Represents a change to the state of the access control.
   */
  public ModifiedAccessControlState getModifiedState() {
    return modifiedState;
  }

  public void setModifiedState(ModifiedAccessControlState modifiedState) {
    this.modifiedState = modifiedState;
  }

  /**
   * Represents a change to the description of the access control.
   */
  public ModifiedString getModifiedDescription() {
    return modifiedDescription;
  }

  public void setModifiedDescription(ModifiedString modifiedDescription) {
    this.modifiedDescription = modifiedDescription;
  }

  /**
   * Represents a change to the policy rule of the access control.
   */
  public ModifiedString getModifiedPolicyRule() {
    return modifiedPolicyRule;
  }

  public void setModifiedPolicyRule(ModifiedString modifiedPolicyRule) {
    this.modifiedPolicyRule = modifiedPolicyRule;
  }

  /**
   * Represents a change to the external/internal state of the access control.
   */
  public ModifiedBoolean getModifiedExternal() {
    return modifiedExternal;
  }

  public void setModifiedExternal(ModifiedBoolean modifiedExternal) {
    this.modifiedExternal = modifiedExternal;
  }

  /**
   * Represents a change to the WHO ABAC rules of the access control.
   */
  public ModifiedWhoAbacRules getModifiedWhoAbacRules() {
    return modifiedWhoAbacRules;
  }

  public void setModifiedWhoAbacRules(ModifiedWhoAbacRules modifiedWhoAbacRules) {
    this.modifiedWhoAbacRules = modifiedWhoAbacRules;
  }

  /**
   * Represents a change to the WHAT ABAC rules of the access control.
   */
  public ModifiedWhatAbacRules getModifiedWhatAbacRules() {
    return modifiedWhatAbacRules;
  }

  public void setModifiedWhatAbacRules(ModifiedWhatAbacRules modifiedWhatAbacRules) {
    this.modifiedWhatAbacRules = modifiedWhatAbacRules;
  }

  /**
   * Represents a change to the filter criteria of the access control.
   */
  public ModifiedFilterCriteria getModifiedFilterCriteria() {
    return modifiedFilterCriteria;
  }

  public void setModifiedFilterCriteria(ModifiedFilterCriteria modifiedFilterCriteria) {
    this.modifiedFilterCriteria = modifiedFilterCriteria;
  }

  /**
   * Represents a change to the completeness of the access control.
   */
  public ModifiedBoolean getModifiedComplete() {
    return modifiedComplete;
  }

  public void setModifiedComplete(ModifiedBoolean modifiedComplete) {
    this.modifiedComplete = modifiedComplete;
  }

  /**
   * Represents a change to the WHO list of the access control.
   */
  public AuditDiffLogConnectionResult getModifiedWhoList() {
    return modifiedWhoList;
  }

  public void setModifiedWhoList(AuditDiffLogConnectionResult modifiedWhoList) {
    this.modifiedWhoList = modifiedWhoList;
  }

  /**
   * Represents a change to the WHAT list of the access control.
   */
  public AuditDiffLogConnectionResult getModifiedWhatList() {
    return modifiedWhatList;
  }

  public void setModifiedWhatList(AuditDiffLogConnectionResult modifiedWhatList) {
    this.modifiedWhatList = modifiedWhatList;
  }

  /**
   * Represents a change to the WHAT access control list of the access control.
   */
  public AuditDiffLogConnectionResult getModifiedWhatAccessControlsList() {
    return modifiedWhatAccessControlsList;
  }

  public void setModifiedWhatAccessControlsList(
      AuditDiffLogConnectionResult modifiedWhatAccessControlsList) {
    this.modifiedWhatAccessControlsList = modifiedWhatAccessControlsList;
  }

  /**
   * Represents a change to the data sources list of the access control.
   */
  public AuditDiffLogConnectionResult getModifiedDataSourceList() {
    return modifiedDataSourceList;
  }

  public void setModifiedDataSourceList(AuditDiffLogConnectionResult modifiedDataSourceList) {
    this.modifiedDataSourceList = modifiedDataSourceList;
  }

  /**
   * Represents a change to the scope/source list of the access control.
   */
  public AuditDiffLogConnectionResult getModifiedScopeList() {
    return modifiedScopeList;
  }

  public void setModifiedScopeList(AuditDiffLogConnectionResult modifiedScopeList) {
    this.modifiedScopeList = modifiedScopeList;
  }

  @Override
  public String toString() {
    return "AccessControlAuditLog{id='" + id + "', accessControl='" + accessControl + "', accessControlLastRevision='" + accessControlLastRevision + "', syncStatus='" + syncStatus + "', name='" + name + "', external='" + external + "', action='" + action + "', modifiedName='" + modifiedName + "', modifiedNamingHint='" + modifiedNamingHint + "', modifiedState='" + modifiedState + "', modifiedDescription='" + modifiedDescription + "', modifiedPolicyRule='" + modifiedPolicyRule + "', modifiedExternal='" + modifiedExternal + "', modifiedWhoAbacRules='" + modifiedWhoAbacRules + "', modifiedWhatAbacRules='" + modifiedWhatAbacRules + "', modifiedFilterCriteria='" + modifiedFilterCriteria + "', modifiedComplete='" + modifiedComplete + "', modifiedWhoList='" + modifiedWhoList + "', modifiedWhatList='" + modifiedWhatList + "', modifiedWhatAccessControlsList='" + modifiedWhatAccessControlsList + "', modifiedDataSourceList='" + modifiedDataSourceList + "', modifiedScopeList='" + modifiedScopeList + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlAuditLog that = (AccessControlAuditLog) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(accessControlLastRevision, that.accessControlLastRevision) &&
        Objects.equals(syncStatus, that.syncStatus) &&
        Objects.equals(name, that.name) &&
        external == that.external &&
        Objects.equals(action, that.action) &&
        Objects.equals(modifiedName, that.modifiedName) &&
        Objects.equals(modifiedNamingHint, that.modifiedNamingHint) &&
        Objects.equals(modifiedState, that.modifiedState) &&
        Objects.equals(modifiedDescription, that.modifiedDescription) &&
        Objects.equals(modifiedPolicyRule, that.modifiedPolicyRule) &&
        Objects.equals(modifiedExternal, that.modifiedExternal) &&
        Objects.equals(modifiedWhoAbacRules, that.modifiedWhoAbacRules) &&
        Objects.equals(modifiedWhatAbacRules, that.modifiedWhatAbacRules) &&
        Objects.equals(modifiedFilterCriteria, that.modifiedFilterCriteria) &&
        Objects.equals(modifiedComplete, that.modifiedComplete) &&
        Objects.equals(modifiedWhoList, that.modifiedWhoList) &&
        Objects.equals(modifiedWhatList, that.modifiedWhatList) &&
        Objects.equals(modifiedWhatAccessControlsList, that.modifiedWhatAccessControlsList) &&
        Objects.equals(modifiedDataSourceList, that.modifiedDataSourceList) &&
        Objects.equals(modifiedScopeList, that.modifiedScopeList);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, accessControl, accessControlLastRevision, syncStatus, name, external, action, modifiedName, modifiedNamingHint, modifiedState, modifiedDescription, modifiedPolicyRule, modifiedExternal, modifiedWhoAbacRules, modifiedWhatAbacRules, modifiedFilterCriteria, modifiedComplete, modifiedWhoList, modifiedWhatList, modifiedWhatAccessControlsList, modifiedDataSourceList, modifiedScopeList);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * ID of the access control that was changed.
     */
    private String id;

    /**
     * Link to the actual access control.
     */
    private AccessControlResult accessControl;

    /**
     * The latest (non-deleted) revision of the access control.
     */
    private AccessControlRevision accessControlLastRevision;

    /**
     * The sync status of this audit item. It indicates if this changes has already been synced to the underlying system or not.
     */
    private SyncStatus syncStatus;

    /**
     * The name of the access control at this point in time.
     */
    private String name;

    /**
     * Whether the access control was internal or external at this point in time.
     */
    private boolean external;

    /**
     * The action of the access control at this point in time.
     */
    private AccessControlAction action;

    /**
     * Represents a change to the name of the access control.
     */
    private ModifiedString modifiedName;

    /**
     * Represents a change to the naming hint of the access control.
     */
    private ModifiedString modifiedNamingHint;

    /**
     * Represents a change to the state of the access control.
     */
    private ModifiedAccessControlState modifiedState;

    /**
     * Represents a change to the description of the access control.
     */
    private ModifiedString modifiedDescription;

    /**
     * Represents a change to the policy rule of the access control.
     */
    private ModifiedString modifiedPolicyRule;

    /**
     * Represents a change to the external/internal state of the access control.
     */
    private ModifiedBoolean modifiedExternal;

    /**
     * Represents a change to the WHO ABAC rules of the access control.
     */
    private ModifiedWhoAbacRules modifiedWhoAbacRules;

    /**
     * Represents a change to the WHAT ABAC rules of the access control.
     */
    private ModifiedWhatAbacRules modifiedWhatAbacRules;

    /**
     * Represents a change to the filter criteria of the access control.
     */
    private ModifiedFilterCriteria modifiedFilterCriteria;

    /**
     * Represents a change to the completeness of the access control.
     */
    private ModifiedBoolean modifiedComplete;

    /**
     * Represents a change to the WHO list of the access control.
     */
    private AuditDiffLogConnectionResult modifiedWhoList;

    /**
     * Represents a change to the WHAT list of the access control.
     */
    private AuditDiffLogConnectionResult modifiedWhatList;

    /**
     * Represents a change to the WHAT access control list of the access control.
     */
    private AuditDiffLogConnectionResult modifiedWhatAccessControlsList;

    /**
     * Represents a change to the data sources list of the access control.
     */
    private AuditDiffLogConnectionResult modifiedDataSourceList;

    /**
     * Represents a change to the scope/source list of the access control.
     */
    private AuditDiffLogConnectionResult modifiedScopeList;

    public AccessControlAuditLog build() {
      AccessControlAuditLog result = new AccessControlAuditLog();
      result.id = this.id;
      result.accessControl = this.accessControl;
      result.accessControlLastRevision = this.accessControlLastRevision;
      result.syncStatus = this.syncStatus;
      result.name = this.name;
      result.external = this.external;
      result.action = this.action;
      result.modifiedName = this.modifiedName;
      result.modifiedNamingHint = this.modifiedNamingHint;
      result.modifiedState = this.modifiedState;
      result.modifiedDescription = this.modifiedDescription;
      result.modifiedPolicyRule = this.modifiedPolicyRule;
      result.modifiedExternal = this.modifiedExternal;
      result.modifiedWhoAbacRules = this.modifiedWhoAbacRules;
      result.modifiedWhatAbacRules = this.modifiedWhatAbacRules;
      result.modifiedFilterCriteria = this.modifiedFilterCriteria;
      result.modifiedComplete = this.modifiedComplete;
      result.modifiedWhoList = this.modifiedWhoList;
      result.modifiedWhatList = this.modifiedWhatList;
      result.modifiedWhatAccessControlsList = this.modifiedWhatAccessControlsList;
      result.modifiedDataSourceList = this.modifiedDataSourceList;
      result.modifiedScopeList = this.modifiedScopeList;
      return result;
    }

    /**
     * ID of the access control that was changed.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * Link to the actual access control.
     */
    public Builder accessControl(AccessControlResult accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The latest (non-deleted) revision of the access control.
     */
    public Builder accessControlLastRevision(AccessControlRevision accessControlLastRevision) {
      this.accessControlLastRevision = accessControlLastRevision;
      return this;
    }

    /**
     * The sync status of this audit item. It indicates if this changes has already been synced to the underlying system or not.
     */
    public Builder syncStatus(SyncStatus syncStatus) {
      this.syncStatus = syncStatus;
      return this;
    }

    /**
     * The name of the access control at this point in time.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * Whether the access control was internal or external at this point in time.
     */
    public Builder external(boolean external) {
      this.external = external;
      return this;
    }

    /**
     * The action of the access control at this point in time.
     */
    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    /**
     * Represents a change to the name of the access control.
     */
    public Builder modifiedName(ModifiedString modifiedName) {
      this.modifiedName = modifiedName;
      return this;
    }

    /**
     * Represents a change to the naming hint of the access control.
     */
    public Builder modifiedNamingHint(ModifiedString modifiedNamingHint) {
      this.modifiedNamingHint = modifiedNamingHint;
      return this;
    }

    /**
     * Represents a change to the state of the access control.
     */
    public Builder modifiedState(ModifiedAccessControlState modifiedState) {
      this.modifiedState = modifiedState;
      return this;
    }

    /**
     * Represents a change to the description of the access control.
     */
    public Builder modifiedDescription(ModifiedString modifiedDescription) {
      this.modifiedDescription = modifiedDescription;
      return this;
    }

    /**
     * Represents a change to the policy rule of the access control.
     */
    public Builder modifiedPolicyRule(ModifiedString modifiedPolicyRule) {
      this.modifiedPolicyRule = modifiedPolicyRule;
      return this;
    }

    /**
     * Represents a change to the external/internal state of the access control.
     */
    public Builder modifiedExternal(ModifiedBoolean modifiedExternal) {
      this.modifiedExternal = modifiedExternal;
      return this;
    }

    /**
     * Represents a change to the WHO ABAC rules of the access control.
     */
    public Builder modifiedWhoAbacRules(ModifiedWhoAbacRules modifiedWhoAbacRules) {
      this.modifiedWhoAbacRules = modifiedWhoAbacRules;
      return this;
    }

    /**
     * Represents a change to the WHAT ABAC rules of the access control.
     */
    public Builder modifiedWhatAbacRules(ModifiedWhatAbacRules modifiedWhatAbacRules) {
      this.modifiedWhatAbacRules = modifiedWhatAbacRules;
      return this;
    }

    /**
     * Represents a change to the filter criteria of the access control.
     */
    public Builder modifiedFilterCriteria(ModifiedFilterCriteria modifiedFilterCriteria) {
      this.modifiedFilterCriteria = modifiedFilterCriteria;
      return this;
    }

    /**
     * Represents a change to the completeness of the access control.
     */
    public Builder modifiedComplete(ModifiedBoolean modifiedComplete) {
      this.modifiedComplete = modifiedComplete;
      return this;
    }

    /**
     * Represents a change to the WHO list of the access control.
     */
    public Builder modifiedWhoList(AuditDiffLogConnectionResult modifiedWhoList) {
      this.modifiedWhoList = modifiedWhoList;
      return this;
    }

    /**
     * Represents a change to the WHAT list of the access control.
     */
    public Builder modifiedWhatList(AuditDiffLogConnectionResult modifiedWhatList) {
      this.modifiedWhatList = modifiedWhatList;
      return this;
    }

    /**
     * Represents a change to the WHAT access control list of the access control.
     */
    public Builder modifiedWhatAccessControlsList(
        AuditDiffLogConnectionResult modifiedWhatAccessControlsList) {
      this.modifiedWhatAccessControlsList = modifiedWhatAccessControlsList;
      return this;
    }

    /**
     * Represents a change to the data sources list of the access control.
     */
    public Builder modifiedDataSourceList(AuditDiffLogConnectionResult modifiedDataSourceList) {
      this.modifiedDataSourceList = modifiedDataSourceList;
      return this;
    }

    /**
     * Represents a change to the scope/source list of the access control.
     */
    public Builder modifiedScopeList(AuditDiffLogConnectionResult modifiedScopeList) {
      this.modifiedScopeList = modifiedScopeList;
      return this;
    }
  }
}
