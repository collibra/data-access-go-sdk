package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object for creating and updating access controls.
 */
@Generated
public class AccessControlInput {
  /**
   * Name of the access control.
   */
  private String name;

  /**
   * Naming hint for the access control, used for generating the actual names in target systems.
   */
  private String namingHint;

  /**
   * Action of the access control to determine if it is a grant, mask, filter or group.
   */
  private AccessControlAction action;

  /**
   * Detailed description of the access control.
   */
  private String description;

  /**
   * In case the access control is a grant (action), this contains the grant category (determining the behavior of the grant).
   */
  private String category;

  /**
   * State of the access control.
   */
  private AccessControlState state;

  /**
   * Source defines the source of the access control, if managed by third party tool.
   */
  private String source;

  /**
   * The list of ABAC rules for calculating the WHO items dynamically. Cannot be used together with whoAbacRulesToAdd or whoAbacRulesToRemove.
   */
  private List<WhoAbacRuleInput> whoAbacRules;

  /**
   * The list of WHO ABAC rules to add to this access control (diff-based update). When the id of an existing WHO ABAC rule is given, that rule is updated in place. Cannot be used together with whoAbacRules.
   */
  private List<WhoAbacRuleInput> whoAbacRulesToAdd;

  /**
   * The list of WHO ABAC rule ids to remove from this access control (diff-based update). Cannot be used together with whoAbacRules.
   */
  private List<String> whoAbacRulesToRemove;

  /**
   * The list of static WHO items for this access control. Cannot be used together with whoItemsToAdd or whoItemsToRemove.
   */
  private List<WhoItemInput> whoItems;

  /**
   * The list of static WHO items to add to this access control (diff-based update). Cannot be used together with whoItems.
   */
  private List<WhoItemInput> whoItemsToAdd;

  /**
   * The list of static WHO items to remove from this access control (diff-based update). Cannot be used together with whoItems.
   */
  private List<WhoItemRemoveInput> whoItemsToRemove;

  /**
   * The list of ABAC rules for calculating the WHAT items dynamically. Cannot be used together with whatAbacRulesToAdd or whatAbacRulesToRemove.
   */
  private List<WhatAbacRuleInput> whatAbacRules;

  /**
   * The list of WHAT ABAC rules to add to this access control (diff-based update). When the id of an existing WHAT ABAC rule is given, that rule is updated in place. Cannot be used together with whatAbacRules.
   */
  private List<WhatAbacRuleInput> whatAbacRulesToAdd;

  /**
   * The list of WHAT ABAC rule ids to remove from this access control (diff-based update). Cannot be used together with whatAbacRules.
   */
  private List<String> whatAbacRulesToRemove;

  /**
   * The list of static WHAT data object items for this access control. Cannot be used together with whatDataObjectsToAdd or whatDataObjectsToRemove.
   */
  private List<AccessControlWhatInputDO> whatDataObjects;

  /**
   * The list of static WHAT access controls for this access control. Cannot be used together with whatAccessControlsToAdd or whatAccessControlsToRemove.
   */
  private List<AccessControlWhatInputAP> whatAccessControls;

  /**
   * The list of static WHAT data objects to add to this access control (diff-based update). Cannot be used together with whatDataObjects.
   */
  private List<AccessControlWhatInputDO> whatDataObjectsToAdd;

  /**
   * The list of static WHAT data objects to remove from this access control (diff-based update). Cannot be used together with whatDataObjects. When permissions and globalPermissions are both omitted, the entire WHAT link is removed. When specific permissions are provided, only those are removed.
   */
  private List<WhatDataObjectRemoveInput> whatDataObjectsToRemove;

  /**
   * The list of static WHAT access controls to add to this access control (diff-based update). Cannot be used together with whatAccessControls.
   */
  private List<AccessControlWhatInputAP> whatAccessControlsToAdd;

  /**
   * The list of static WHAT access control IDs to remove from this access control (diff-based update). Cannot be used together with whatAccessControls.
   */
  private List<String> whatAccessControlsToRemove;

  /**
   * The policy rule as a string. This is used only for certain cases, like imported row-level filters and column masks or for row-level filters that are implemented like this.
   */
  private String policyRule;

  /**
   * For access controls with `action=Filter`, this contains the boolean expression determining the filter criteria.
   */
  private DataComparisonExpressionInput filterCriteria;

  /**
   * The data sources that this access control will get deployed to. Cannot be used together with dataSourcesToAdd or dataSourcesToRemove.
   */
  private List<AccessControlDataSourceInput> dataSources;

  /**
   * The list of data sources to add to this access control (diff-based update). Cannot be used together with dataSources.
   */
  private List<AccessControlDataSourceInput> dataSourcesToAdd;

  /**
   * The list of data source IDs to remove from this access control (diff-based update). Cannot be used together with dataSources. Removing a data source also removes the WHAT data objects and WHAT access controls that reside on that data source.
   */
  private List<String> dataSourcesToRemove;

  private String commonWhatDataObjectId;

  /**
   * The locks that should apply to this access control.
   */
  private List<AccessControlLockDataInput> locks;

  /**
   * Indicates whether the access control is managed externally (in the Data Source) or internally (in the Collibra Data Access application).
   */
  private Boolean external;

  /**
   * Marks this access control as volatile. Cannot be set on Mask or Filter actions.
   */
  private Boolean _volatile;

  /**
   * When provided on creation, a role asset link to this Collibra asset is created atomically together with the access control. Only valid for Roles (action=Grant).
   */
  private String linkedAssetId;

  public AccessControlInput() {
  }

  public AccessControlInput(String name, String namingHint, AccessControlAction action,
      String description, String category, AccessControlState state, String source,
      List<WhoAbacRuleInput> whoAbacRules, List<WhoAbacRuleInput> whoAbacRulesToAdd,
      List<String> whoAbacRulesToRemove, List<WhoItemInput> whoItems,
      List<WhoItemInput> whoItemsToAdd, List<WhoItemRemoveInput> whoItemsToRemove,
      List<WhatAbacRuleInput> whatAbacRules, List<WhatAbacRuleInput> whatAbacRulesToAdd,
      List<String> whatAbacRulesToRemove, List<AccessControlWhatInputDO> whatDataObjects,
      List<AccessControlWhatInputAP> whatAccessControls,
      List<AccessControlWhatInputDO> whatDataObjectsToAdd,
      List<WhatDataObjectRemoveInput> whatDataObjectsToRemove,
      List<AccessControlWhatInputAP> whatAccessControlsToAdd,
      List<String> whatAccessControlsToRemove, String policyRule,
      DataComparisonExpressionInput filterCriteria, List<AccessControlDataSourceInput> dataSources,
      List<AccessControlDataSourceInput> dataSourcesToAdd, List<String> dataSourcesToRemove,
      String commonWhatDataObjectId, List<AccessControlLockDataInput> locks, Boolean external,
      Boolean _volatile, String linkedAssetId) {
    this.name = name;
    this.namingHint = namingHint;
    this.action = action;
    this.description = description;
    this.category = category;
    this.state = state;
    this.source = source;
    this.whoAbacRules = whoAbacRules;
    this.whoAbacRulesToAdd = whoAbacRulesToAdd;
    this.whoAbacRulesToRemove = whoAbacRulesToRemove;
    this.whoItems = whoItems;
    this.whoItemsToAdd = whoItemsToAdd;
    this.whoItemsToRemove = whoItemsToRemove;
    this.whatAbacRules = whatAbacRules;
    this.whatAbacRulesToAdd = whatAbacRulesToAdd;
    this.whatAbacRulesToRemove = whatAbacRulesToRemove;
    this.whatDataObjects = whatDataObjects;
    this.whatAccessControls = whatAccessControls;
    this.whatDataObjectsToAdd = whatDataObjectsToAdd;
    this.whatDataObjectsToRemove = whatDataObjectsToRemove;
    this.whatAccessControlsToAdd = whatAccessControlsToAdd;
    this.whatAccessControlsToRemove = whatAccessControlsToRemove;
    this.policyRule = policyRule;
    this.filterCriteria = filterCriteria;
    this.dataSources = dataSources;
    this.dataSourcesToAdd = dataSourcesToAdd;
    this.dataSourcesToRemove = dataSourcesToRemove;
    this.commonWhatDataObjectId = commonWhatDataObjectId;
    this.locks = locks;
    this.external = external;
    this._volatile = _volatile;
    this.linkedAssetId = linkedAssetId;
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
   * In case the access control is a grant (action), this contains the grant category (determining the behavior of the grant).
   */
  public String getCategory() {
    return category;
  }

  public void setCategory(String category) {
    this.category = category;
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
   * Source defines the source of the access control, if managed by third party tool.
   */
  public String getSource() {
    return source;
  }

  public void setSource(String source) {
    this.source = source;
  }

  /**
   * The list of ABAC rules for calculating the WHO items dynamically. Cannot be used together with whoAbacRulesToAdd or whoAbacRulesToRemove.
   */
  public List<WhoAbacRuleInput> getWhoAbacRules() {
    return whoAbacRules;
  }

  public void setWhoAbacRules(List<WhoAbacRuleInput> whoAbacRules) {
    this.whoAbacRules = whoAbacRules;
  }

  /**
   * The list of WHO ABAC rules to add to this access control (diff-based update). When the id of an existing WHO ABAC rule is given, that rule is updated in place. Cannot be used together with whoAbacRules.
   */
  public List<WhoAbacRuleInput> getWhoAbacRulesToAdd() {
    return whoAbacRulesToAdd;
  }

  public void setWhoAbacRulesToAdd(List<WhoAbacRuleInput> whoAbacRulesToAdd) {
    this.whoAbacRulesToAdd = whoAbacRulesToAdd;
  }

  /**
   * The list of WHO ABAC rule ids to remove from this access control (diff-based update). Cannot be used together with whoAbacRules.
   */
  public List<String> getWhoAbacRulesToRemove() {
    return whoAbacRulesToRemove;
  }

  public void setWhoAbacRulesToRemove(List<String> whoAbacRulesToRemove) {
    this.whoAbacRulesToRemove = whoAbacRulesToRemove;
  }

  /**
   * The list of static WHO items for this access control. Cannot be used together with whoItemsToAdd or whoItemsToRemove.
   */
  public List<WhoItemInput> getWhoItems() {
    return whoItems;
  }

  public void setWhoItems(List<WhoItemInput> whoItems) {
    this.whoItems = whoItems;
  }

  /**
   * The list of static WHO items to add to this access control (diff-based update). Cannot be used together with whoItems.
   */
  public List<WhoItemInput> getWhoItemsToAdd() {
    return whoItemsToAdd;
  }

  public void setWhoItemsToAdd(List<WhoItemInput> whoItemsToAdd) {
    this.whoItemsToAdd = whoItemsToAdd;
  }

  /**
   * The list of static WHO items to remove from this access control (diff-based update). Cannot be used together with whoItems.
   */
  public List<WhoItemRemoveInput> getWhoItemsToRemove() {
    return whoItemsToRemove;
  }

  public void setWhoItemsToRemove(List<WhoItemRemoveInput> whoItemsToRemove) {
    this.whoItemsToRemove = whoItemsToRemove;
  }

  /**
   * The list of ABAC rules for calculating the WHAT items dynamically. Cannot be used together with whatAbacRulesToAdd or whatAbacRulesToRemove.
   */
  public List<WhatAbacRuleInput> getWhatAbacRules() {
    return whatAbacRules;
  }

  public void setWhatAbacRules(List<WhatAbacRuleInput> whatAbacRules) {
    this.whatAbacRules = whatAbacRules;
  }

  /**
   * The list of WHAT ABAC rules to add to this access control (diff-based update). When the id of an existing WHAT ABAC rule is given, that rule is updated in place. Cannot be used together with whatAbacRules.
   */
  public List<WhatAbacRuleInput> getWhatAbacRulesToAdd() {
    return whatAbacRulesToAdd;
  }

  public void setWhatAbacRulesToAdd(List<WhatAbacRuleInput> whatAbacRulesToAdd) {
    this.whatAbacRulesToAdd = whatAbacRulesToAdd;
  }

  /**
   * The list of WHAT ABAC rule ids to remove from this access control (diff-based update). Cannot be used together with whatAbacRules.
   */
  public List<String> getWhatAbacRulesToRemove() {
    return whatAbacRulesToRemove;
  }

  public void setWhatAbacRulesToRemove(List<String> whatAbacRulesToRemove) {
    this.whatAbacRulesToRemove = whatAbacRulesToRemove;
  }

  /**
   * The list of static WHAT data object items for this access control. Cannot be used together with whatDataObjectsToAdd or whatDataObjectsToRemove.
   */
  public List<AccessControlWhatInputDO> getWhatDataObjects() {
    return whatDataObjects;
  }

  public void setWhatDataObjects(List<AccessControlWhatInputDO> whatDataObjects) {
    this.whatDataObjects = whatDataObjects;
  }

  /**
   * The list of static WHAT access controls for this access control. Cannot be used together with whatAccessControlsToAdd or whatAccessControlsToRemove.
   */
  public List<AccessControlWhatInputAP> getWhatAccessControls() {
    return whatAccessControls;
  }

  public void setWhatAccessControls(List<AccessControlWhatInputAP> whatAccessControls) {
    this.whatAccessControls = whatAccessControls;
  }

  /**
   * The list of static WHAT data objects to add to this access control (diff-based update). Cannot be used together with whatDataObjects.
   */
  public List<AccessControlWhatInputDO> getWhatDataObjectsToAdd() {
    return whatDataObjectsToAdd;
  }

  public void setWhatDataObjectsToAdd(List<AccessControlWhatInputDO> whatDataObjectsToAdd) {
    this.whatDataObjectsToAdd = whatDataObjectsToAdd;
  }

  /**
   * The list of static WHAT data objects to remove from this access control (diff-based update). Cannot be used together with whatDataObjects. When permissions and globalPermissions are both omitted, the entire WHAT link is removed. When specific permissions are provided, only those are removed.
   */
  public List<WhatDataObjectRemoveInput> getWhatDataObjectsToRemove() {
    return whatDataObjectsToRemove;
  }

  public void setWhatDataObjectsToRemove(List<WhatDataObjectRemoveInput> whatDataObjectsToRemove) {
    this.whatDataObjectsToRemove = whatDataObjectsToRemove;
  }

  /**
   * The list of static WHAT access controls to add to this access control (diff-based update). Cannot be used together with whatAccessControls.
   */
  public List<AccessControlWhatInputAP> getWhatAccessControlsToAdd() {
    return whatAccessControlsToAdd;
  }

  public void setWhatAccessControlsToAdd(List<AccessControlWhatInputAP> whatAccessControlsToAdd) {
    this.whatAccessControlsToAdd = whatAccessControlsToAdd;
  }

  /**
   * The list of static WHAT access control IDs to remove from this access control (diff-based update). Cannot be used together with whatAccessControls.
   */
  public List<String> getWhatAccessControlsToRemove() {
    return whatAccessControlsToRemove;
  }

  public void setWhatAccessControlsToRemove(List<String> whatAccessControlsToRemove) {
    this.whatAccessControlsToRemove = whatAccessControlsToRemove;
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
   * For access controls with `action=Filter`, this contains the boolean expression determining the filter criteria.
   */
  public DataComparisonExpressionInput getFilterCriteria() {
    return filterCriteria;
  }

  public void setFilterCriteria(DataComparisonExpressionInput filterCriteria) {
    this.filterCriteria = filterCriteria;
  }

  /**
   * The data sources that this access control will get deployed to. Cannot be used together with dataSourcesToAdd or dataSourcesToRemove.
   */
  public List<AccessControlDataSourceInput> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<AccessControlDataSourceInput> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * The list of data sources to add to this access control (diff-based update). Cannot be used together with dataSources.
   */
  public List<AccessControlDataSourceInput> getDataSourcesToAdd() {
    return dataSourcesToAdd;
  }

  public void setDataSourcesToAdd(List<AccessControlDataSourceInput> dataSourcesToAdd) {
    this.dataSourcesToAdd = dataSourcesToAdd;
  }

  /**
   * The list of data source IDs to remove from this access control (diff-based update). Cannot be used together with dataSources. Removing a data source also removes the WHAT data objects and WHAT access controls that reside on that data source.
   */
  public List<String> getDataSourcesToRemove() {
    return dataSourcesToRemove;
  }

  public void setDataSourcesToRemove(List<String> dataSourcesToRemove) {
    this.dataSourcesToRemove = dataSourcesToRemove;
  }

  public String getCommonWhatDataObjectId() {
    return commonWhatDataObjectId;
  }

  public void setCommonWhatDataObjectId(String commonWhatDataObjectId) {
    this.commonWhatDataObjectId = commonWhatDataObjectId;
  }

  /**
   * The locks that should apply to this access control.
   */
  public List<AccessControlLockDataInput> getLocks() {
    return locks;
  }

  public void setLocks(List<AccessControlLockDataInput> locks) {
    this.locks = locks;
  }

  /**
   * Indicates whether the access control is managed externally (in the Data Source) or internally (in the Collibra Data Access application).
   */
  public Boolean getExternal() {
    return external;
  }

  public void setExternal(Boolean external) {
    this.external = external;
  }

  /**
   * Marks this access control as volatile. Cannot be set on Mask or Filter actions.
   */
  public Boolean getVolatile() {
    return _volatile;
  }

  public void setVolatile(Boolean _volatile) {
    this._volatile = _volatile;
  }

  /**
   * When provided on creation, a role asset link to this Collibra asset is created atomically together with the access control. Only valid for Roles (action=Grant).
   */
  public String getLinkedAssetId() {
    return linkedAssetId;
  }

  public void setLinkedAssetId(String linkedAssetId) {
    this.linkedAssetId = linkedAssetId;
  }

  @Override
  public String toString() {
    return "AccessControlInput{name='" + name + "', namingHint='" + namingHint + "', action='" + action + "', description='" + description + "', category='" + category + "', state='" + state + "', source='" + source + "', whoAbacRules='" + whoAbacRules + "', whoAbacRulesToAdd='" + whoAbacRulesToAdd + "', whoAbacRulesToRemove='" + whoAbacRulesToRemove + "', whoItems='" + whoItems + "', whoItemsToAdd='" + whoItemsToAdd + "', whoItemsToRemove='" + whoItemsToRemove + "', whatAbacRules='" + whatAbacRules + "', whatAbacRulesToAdd='" + whatAbacRulesToAdd + "', whatAbacRulesToRemove='" + whatAbacRulesToRemove + "', whatDataObjects='" + whatDataObjects + "', whatAccessControls='" + whatAccessControls + "', whatDataObjectsToAdd='" + whatDataObjectsToAdd + "', whatDataObjectsToRemove='" + whatDataObjectsToRemove + "', whatAccessControlsToAdd='" + whatAccessControlsToAdd + "', whatAccessControlsToRemove='" + whatAccessControlsToRemove + "', policyRule='" + policyRule + "', filterCriteria='" + filterCriteria + "', dataSources='" + dataSources + "', dataSourcesToAdd='" + dataSourcesToAdd + "', dataSourcesToRemove='" + dataSourcesToRemove + "', commonWhatDataObjectId='" + commonWhatDataObjectId + "', locks='" + locks + "', external='" + external + "', volatile='" + _volatile + "', linkedAssetId='" + linkedAssetId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlInput that = (AccessControlInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(namingHint, that.namingHint) &&
        Objects.equals(action, that.action) &&
        Objects.equals(description, that.description) &&
        Objects.equals(category, that.category) &&
        Objects.equals(state, that.state) &&
        Objects.equals(source, that.source) &&
        Objects.equals(whoAbacRules, that.whoAbacRules) &&
        Objects.equals(whoAbacRulesToAdd, that.whoAbacRulesToAdd) &&
        Objects.equals(whoAbacRulesToRemove, that.whoAbacRulesToRemove) &&
        Objects.equals(whoItems, that.whoItems) &&
        Objects.equals(whoItemsToAdd, that.whoItemsToAdd) &&
        Objects.equals(whoItemsToRemove, that.whoItemsToRemove) &&
        Objects.equals(whatAbacRules, that.whatAbacRules) &&
        Objects.equals(whatAbacRulesToAdd, that.whatAbacRulesToAdd) &&
        Objects.equals(whatAbacRulesToRemove, that.whatAbacRulesToRemove) &&
        Objects.equals(whatDataObjects, that.whatDataObjects) &&
        Objects.equals(whatAccessControls, that.whatAccessControls) &&
        Objects.equals(whatDataObjectsToAdd, that.whatDataObjectsToAdd) &&
        Objects.equals(whatDataObjectsToRemove, that.whatDataObjectsToRemove) &&
        Objects.equals(whatAccessControlsToAdd, that.whatAccessControlsToAdd) &&
        Objects.equals(whatAccessControlsToRemove, that.whatAccessControlsToRemove) &&
        Objects.equals(policyRule, that.policyRule) &&
        Objects.equals(filterCriteria, that.filterCriteria) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(dataSourcesToAdd, that.dataSourcesToAdd) &&
        Objects.equals(dataSourcesToRemove, that.dataSourcesToRemove) &&
        Objects.equals(commonWhatDataObjectId, that.commonWhatDataObjectId) &&
        Objects.equals(locks, that.locks) &&
        Objects.equals(external, that.external) &&
        Objects.equals(_volatile, that._volatile) &&
        Objects.equals(linkedAssetId, that.linkedAssetId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, namingHint, action, description, category, state, source, whoAbacRules, whoAbacRulesToAdd, whoAbacRulesToRemove, whoItems, whoItemsToAdd, whoItemsToRemove, whatAbacRules, whatAbacRulesToAdd, whatAbacRulesToRemove, whatDataObjects, whatAccessControls, whatDataObjectsToAdd, whatDataObjectsToRemove, whatAccessControlsToAdd, whatAccessControlsToRemove, policyRule, filterCriteria, dataSources, dataSourcesToAdd, dataSourcesToRemove, commonWhatDataObjectId, locks, external, _volatile, linkedAssetId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Name of the access control.
     */
    private String name;

    /**
     * Naming hint for the access control, used for generating the actual names in target systems.
     */
    private String namingHint;

    /**
     * Action of the access control to determine if it is a grant, mask, filter or group.
     */
    private AccessControlAction action;

    /**
     * Detailed description of the access control.
     */
    private String description;

    /**
     * In case the access control is a grant (action), this contains the grant category (determining the behavior of the grant).
     */
    private String category;

    /**
     * State of the access control.
     */
    private AccessControlState state;

    /**
     * Source defines the source of the access control, if managed by third party tool.
     */
    private String source;

    /**
     * The list of ABAC rules for calculating the WHO items dynamically. Cannot be used together with whoAbacRulesToAdd or whoAbacRulesToRemove.
     */
    private List<WhoAbacRuleInput> whoAbacRules;

    /**
     * The list of WHO ABAC rules to add to this access control (diff-based update). When the id of an existing WHO ABAC rule is given, that rule is updated in place. Cannot be used together with whoAbacRules.
     */
    private List<WhoAbacRuleInput> whoAbacRulesToAdd;

    /**
     * The list of WHO ABAC rule ids to remove from this access control (diff-based update). Cannot be used together with whoAbacRules.
     */
    private List<String> whoAbacRulesToRemove;

    /**
     * The list of static WHO items for this access control. Cannot be used together with whoItemsToAdd or whoItemsToRemove.
     */
    private List<WhoItemInput> whoItems;

    /**
     * The list of static WHO items to add to this access control (diff-based update). Cannot be used together with whoItems.
     */
    private List<WhoItemInput> whoItemsToAdd;

    /**
     * The list of static WHO items to remove from this access control (diff-based update). Cannot be used together with whoItems.
     */
    private List<WhoItemRemoveInput> whoItemsToRemove;

    /**
     * The list of ABAC rules for calculating the WHAT items dynamically. Cannot be used together with whatAbacRulesToAdd or whatAbacRulesToRemove.
     */
    private List<WhatAbacRuleInput> whatAbacRules;

    /**
     * The list of WHAT ABAC rules to add to this access control (diff-based update). When the id of an existing WHAT ABAC rule is given, that rule is updated in place. Cannot be used together with whatAbacRules.
     */
    private List<WhatAbacRuleInput> whatAbacRulesToAdd;

    /**
     * The list of WHAT ABAC rule ids to remove from this access control (diff-based update). Cannot be used together with whatAbacRules.
     */
    private List<String> whatAbacRulesToRemove;

    /**
     * The list of static WHAT data object items for this access control. Cannot be used together with whatDataObjectsToAdd or whatDataObjectsToRemove.
     */
    private List<AccessControlWhatInputDO> whatDataObjects;

    /**
     * The list of static WHAT access controls for this access control. Cannot be used together with whatAccessControlsToAdd or whatAccessControlsToRemove.
     */
    private List<AccessControlWhatInputAP> whatAccessControls;

    /**
     * The list of static WHAT data objects to add to this access control (diff-based update). Cannot be used together with whatDataObjects.
     */
    private List<AccessControlWhatInputDO> whatDataObjectsToAdd;

    /**
     * The list of static WHAT data objects to remove from this access control (diff-based update). Cannot be used together with whatDataObjects. When permissions and globalPermissions are both omitted, the entire WHAT link is removed. When specific permissions are provided, only those are removed.
     */
    private List<WhatDataObjectRemoveInput> whatDataObjectsToRemove;

    /**
     * The list of static WHAT access controls to add to this access control (diff-based update). Cannot be used together with whatAccessControls.
     */
    private List<AccessControlWhatInputAP> whatAccessControlsToAdd;

    /**
     * The list of static WHAT access control IDs to remove from this access control (diff-based update). Cannot be used together with whatAccessControls.
     */
    private List<String> whatAccessControlsToRemove;

    /**
     * The policy rule as a string. This is used only for certain cases, like imported row-level filters and column masks or for row-level filters that are implemented like this.
     */
    private String policyRule;

    /**
     * For access controls with `action=Filter`, this contains the boolean expression determining the filter criteria.
     */
    private DataComparisonExpressionInput filterCriteria;

    /**
     * The data sources that this access control will get deployed to. Cannot be used together with dataSourcesToAdd or dataSourcesToRemove.
     */
    private List<AccessControlDataSourceInput> dataSources;

    /**
     * The list of data sources to add to this access control (diff-based update). Cannot be used together with dataSources.
     */
    private List<AccessControlDataSourceInput> dataSourcesToAdd;

    /**
     * The list of data source IDs to remove from this access control (diff-based update). Cannot be used together with dataSources. Removing a data source also removes the WHAT data objects and WHAT access controls that reside on that data source.
     */
    private List<String> dataSourcesToRemove;

    private String commonWhatDataObjectId;

    /**
     * The locks that should apply to this access control.
     */
    private List<AccessControlLockDataInput> locks;

    /**
     * Indicates whether the access control is managed externally (in the Data Source) or internally (in the Collibra Data Access application).
     */
    private Boolean external;

    /**
     * Marks this access control as volatile. Cannot be set on Mask or Filter actions.
     */
    private Boolean _volatile;

    /**
     * When provided on creation, a role asset link to this Collibra asset is created atomically together with the access control. Only valid for Roles (action=Grant).
     */
    private String linkedAssetId;

    public AccessControlInput build() {
      AccessControlInput result = new AccessControlInput();
      result.name = this.name;
      result.namingHint = this.namingHint;
      result.action = this.action;
      result.description = this.description;
      result.category = this.category;
      result.state = this.state;
      result.source = this.source;
      result.whoAbacRules = this.whoAbacRules;
      result.whoAbacRulesToAdd = this.whoAbacRulesToAdd;
      result.whoAbacRulesToRemove = this.whoAbacRulesToRemove;
      result.whoItems = this.whoItems;
      result.whoItemsToAdd = this.whoItemsToAdd;
      result.whoItemsToRemove = this.whoItemsToRemove;
      result.whatAbacRules = this.whatAbacRules;
      result.whatAbacRulesToAdd = this.whatAbacRulesToAdd;
      result.whatAbacRulesToRemove = this.whatAbacRulesToRemove;
      result.whatDataObjects = this.whatDataObjects;
      result.whatAccessControls = this.whatAccessControls;
      result.whatDataObjectsToAdd = this.whatDataObjectsToAdd;
      result.whatDataObjectsToRemove = this.whatDataObjectsToRemove;
      result.whatAccessControlsToAdd = this.whatAccessControlsToAdd;
      result.whatAccessControlsToRemove = this.whatAccessControlsToRemove;
      result.policyRule = this.policyRule;
      result.filterCriteria = this.filterCriteria;
      result.dataSources = this.dataSources;
      result.dataSourcesToAdd = this.dataSourcesToAdd;
      result.dataSourcesToRemove = this.dataSourcesToRemove;
      result.commonWhatDataObjectId = this.commonWhatDataObjectId;
      result.locks = this.locks;
      result.external = this.external;
      result._volatile = this._volatile;
      result.linkedAssetId = this.linkedAssetId;
      return result;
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
     * In case the access control is a grant (action), this contains the grant category (determining the behavior of the grant).
     */
    public Builder category(String category) {
      this.category = category;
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
     * Source defines the source of the access control, if managed by third party tool.
     */
    public Builder source(String source) {
      this.source = source;
      return this;
    }

    /**
     * The list of ABAC rules for calculating the WHO items dynamically. Cannot be used together with whoAbacRulesToAdd or whoAbacRulesToRemove.
     */
    public Builder whoAbacRules(List<WhoAbacRuleInput> whoAbacRules) {
      this.whoAbacRules = whoAbacRules;
      return this;
    }

    /**
     * The list of WHO ABAC rules to add to this access control (diff-based update). When the id of an existing WHO ABAC rule is given, that rule is updated in place. Cannot be used together with whoAbacRules.
     */
    public Builder whoAbacRulesToAdd(List<WhoAbacRuleInput> whoAbacRulesToAdd) {
      this.whoAbacRulesToAdd = whoAbacRulesToAdd;
      return this;
    }

    /**
     * The list of WHO ABAC rule ids to remove from this access control (diff-based update). Cannot be used together with whoAbacRules.
     */
    public Builder whoAbacRulesToRemove(List<String> whoAbacRulesToRemove) {
      this.whoAbacRulesToRemove = whoAbacRulesToRemove;
      return this;
    }

    /**
     * The list of static WHO items for this access control. Cannot be used together with whoItemsToAdd or whoItemsToRemove.
     */
    public Builder whoItems(List<WhoItemInput> whoItems) {
      this.whoItems = whoItems;
      return this;
    }

    /**
     * The list of static WHO items to add to this access control (diff-based update). Cannot be used together with whoItems.
     */
    public Builder whoItemsToAdd(List<WhoItemInput> whoItemsToAdd) {
      this.whoItemsToAdd = whoItemsToAdd;
      return this;
    }

    /**
     * The list of static WHO items to remove from this access control (diff-based update). Cannot be used together with whoItems.
     */
    public Builder whoItemsToRemove(List<WhoItemRemoveInput> whoItemsToRemove) {
      this.whoItemsToRemove = whoItemsToRemove;
      return this;
    }

    /**
     * The list of ABAC rules for calculating the WHAT items dynamically. Cannot be used together with whatAbacRulesToAdd or whatAbacRulesToRemove.
     */
    public Builder whatAbacRules(List<WhatAbacRuleInput> whatAbacRules) {
      this.whatAbacRules = whatAbacRules;
      return this;
    }

    /**
     * The list of WHAT ABAC rules to add to this access control (diff-based update). When the id of an existing WHAT ABAC rule is given, that rule is updated in place. Cannot be used together with whatAbacRules.
     */
    public Builder whatAbacRulesToAdd(List<WhatAbacRuleInput> whatAbacRulesToAdd) {
      this.whatAbacRulesToAdd = whatAbacRulesToAdd;
      return this;
    }

    /**
     * The list of WHAT ABAC rule ids to remove from this access control (diff-based update). Cannot be used together with whatAbacRules.
     */
    public Builder whatAbacRulesToRemove(List<String> whatAbacRulesToRemove) {
      this.whatAbacRulesToRemove = whatAbacRulesToRemove;
      return this;
    }

    /**
     * The list of static WHAT data object items for this access control. Cannot be used together with whatDataObjectsToAdd or whatDataObjectsToRemove.
     */
    public Builder whatDataObjects(List<AccessControlWhatInputDO> whatDataObjects) {
      this.whatDataObjects = whatDataObjects;
      return this;
    }

    /**
     * The list of static WHAT access controls for this access control. Cannot be used together with whatAccessControlsToAdd or whatAccessControlsToRemove.
     */
    public Builder whatAccessControls(List<AccessControlWhatInputAP> whatAccessControls) {
      this.whatAccessControls = whatAccessControls;
      return this;
    }

    /**
     * The list of static WHAT data objects to add to this access control (diff-based update). Cannot be used together with whatDataObjects.
     */
    public Builder whatDataObjectsToAdd(List<AccessControlWhatInputDO> whatDataObjectsToAdd) {
      this.whatDataObjectsToAdd = whatDataObjectsToAdd;
      return this;
    }

    /**
     * The list of static WHAT data objects to remove from this access control (diff-based update). Cannot be used together with whatDataObjects. When permissions and globalPermissions are both omitted, the entire WHAT link is removed. When specific permissions are provided, only those are removed.
     */
    public Builder whatDataObjectsToRemove(
        List<WhatDataObjectRemoveInput> whatDataObjectsToRemove) {
      this.whatDataObjectsToRemove = whatDataObjectsToRemove;
      return this;
    }

    /**
     * The list of static WHAT access controls to add to this access control (diff-based update). Cannot be used together with whatAccessControls.
     */
    public Builder whatAccessControlsToAdd(List<AccessControlWhatInputAP> whatAccessControlsToAdd) {
      this.whatAccessControlsToAdd = whatAccessControlsToAdd;
      return this;
    }

    /**
     * The list of static WHAT access control IDs to remove from this access control (diff-based update). Cannot be used together with whatAccessControls.
     */
    public Builder whatAccessControlsToRemove(List<String> whatAccessControlsToRemove) {
      this.whatAccessControlsToRemove = whatAccessControlsToRemove;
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
     * For access controls with `action=Filter`, this contains the boolean expression determining the filter criteria.
     */
    public Builder filterCriteria(DataComparisonExpressionInput filterCriteria) {
      this.filterCriteria = filterCriteria;
      return this;
    }

    /**
     * The data sources that this access control will get deployed to. Cannot be used together with dataSourcesToAdd or dataSourcesToRemove.
     */
    public Builder dataSources(List<AccessControlDataSourceInput> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * The list of data sources to add to this access control (diff-based update). Cannot be used together with dataSources.
     */
    public Builder dataSourcesToAdd(List<AccessControlDataSourceInput> dataSourcesToAdd) {
      this.dataSourcesToAdd = dataSourcesToAdd;
      return this;
    }

    /**
     * The list of data source IDs to remove from this access control (diff-based update). Cannot be used together with dataSources. Removing a data source also removes the WHAT data objects and WHAT access controls that reside on that data source.
     */
    public Builder dataSourcesToRemove(List<String> dataSourcesToRemove) {
      this.dataSourcesToRemove = dataSourcesToRemove;
      return this;
    }

    public Builder commonWhatDataObjectId(String commonWhatDataObjectId) {
      this.commonWhatDataObjectId = commonWhatDataObjectId;
      return this;
    }

    /**
     * The locks that should apply to this access control.
     */
    public Builder locks(List<AccessControlLockDataInput> locks) {
      this.locks = locks;
      return this;
    }

    /**
     * Indicates whether the access control is managed externally (in the Data Source) or internally (in the Collibra Data Access application).
     */
    public Builder external(Boolean external) {
      this.external = external;
      return this;
    }

    /**
     * Marks this access control as volatile. Cannot be set on Mask or Filter actions.
     */
    public Builder _volatile(Boolean _volatile) {
      this._volatile = _volatile;
      return this;
    }

    /**
     * When provided on creation, a role asset link to this Collibra asset is created atomically together with the access control. Only valid for Roles (action=Grant).
     */
    public Builder linkedAssetId(String linkedAssetId) {
      this.linkedAssetId = linkedAssetId;
      return this;
    }
  }
}
