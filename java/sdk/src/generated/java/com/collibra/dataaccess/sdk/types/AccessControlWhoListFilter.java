package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * For filtering the WHO items of an access control. When using multiple filter options, all these options need to apply to return the item.
 */
@Generated
public class AccessControlWhoListFilter {
  /**
   * To only filter on either grants or promises.
   */
  private AccessWhoItemType whoType;

  /**
   * Only get the WHO item for a specific user.
   */
  private String targetUser;

  /**
   * Only get the WHO item for a specific access control.
   */
  private String targetAccessControl;

  /**
   * Only get WHO items with a specific type (User or AccessControl)
   */
  private EntityType entityType;

  /**
   * Only get AccessControl WHO items with this action (e.g. `GrantVariation` to list a role's variations). Deleted access controls are excluded when this filter is set. Only applicable to the non-unpacked who-list.
   */
  private AccessControlAction accessControlAction;

  /**
   * Only get AccessControl WHO items in one of these states. When omitted, members of every state are returned. Only applicable to the non-unpacked who-list.
   */
  private List<AccessControlState> states;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * Optional ABAC rule to filter the who-list on. Only applicable when requesting users who-list without unpacking
   */
  private String abacRule;

  /**
   * Narrow the list to WHO links provisioned by a specific source. Pass `Internal` to return only Raito-managed links, or `Scim` for SCIM-provisioned ones. Only applies when not unpacking.
   */
  private AccessWhoSource whoSource;

  public AccessControlWhoListFilter() {
  }

  public AccessControlWhoListFilter(AccessWhoItemType whoType, String targetUser,
      String targetAccessControl, EntityType entityType, AccessControlAction accessControlAction,
      List<AccessControlState> states, String search, String abacRule, AccessWhoSource whoSource) {
    this.whoType = whoType;
    this.targetUser = targetUser;
    this.targetAccessControl = targetAccessControl;
    this.entityType = entityType;
    this.accessControlAction = accessControlAction;
    this.states = states;
    this.search = search;
    this.abacRule = abacRule;
    this.whoSource = whoSource;
  }

  /**
   * To only filter on either grants or promises.
   */
  public AccessWhoItemType getWhoType() {
    return whoType;
  }

  public void setWhoType(AccessWhoItemType whoType) {
    this.whoType = whoType;
  }

  /**
   * Only get the WHO item for a specific user.
   */
  public String getTargetUser() {
    return targetUser;
  }

  public void setTargetUser(String targetUser) {
    this.targetUser = targetUser;
  }

  /**
   * Only get the WHO item for a specific access control.
   */
  public String getTargetAccessControl() {
    return targetAccessControl;
  }

  public void setTargetAccessControl(String targetAccessControl) {
    this.targetAccessControl = targetAccessControl;
  }

  /**
   * Only get WHO items with a specific type (User or AccessControl)
   */
  public EntityType getEntityType() {
    return entityType;
  }

  public void setEntityType(EntityType entityType) {
    this.entityType = entityType;
  }

  /**
   * Only get AccessControl WHO items with this action (e.g. `GrantVariation` to list a role's variations). Deleted access controls are excluded when this filter is set. Only applicable to the non-unpacked who-list.
   */
  public AccessControlAction getAccessControlAction() {
    return accessControlAction;
  }

  public void setAccessControlAction(AccessControlAction accessControlAction) {
    this.accessControlAction = accessControlAction;
  }

  /**
   * Only get AccessControl WHO items in one of these states. When omitted, members of every state are returned. Only applicable to the non-unpacked who-list.
   */
  public List<AccessControlState> getStates() {
    return states;
  }

  public void setStates(List<AccessControlState> states) {
    this.states = states;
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
   * Optional ABAC rule to filter the who-list on. Only applicable when requesting users who-list without unpacking
   */
  public String getAbacRule() {
    return abacRule;
  }

  public void setAbacRule(String abacRule) {
    this.abacRule = abacRule;
  }

  /**
   * Narrow the list to WHO links provisioned by a specific source. Pass `Internal` to return only Raito-managed links, or `Scim` for SCIM-provisioned ones. Only applies when not unpacking.
   */
  public AccessWhoSource getWhoSource() {
    return whoSource;
  }

  public void setWhoSource(AccessWhoSource whoSource) {
    this.whoSource = whoSource;
  }

  @Override
  public String toString() {
    return "AccessControlWhoListFilter{whoType='" + whoType + "', targetUser='" + targetUser + "', targetAccessControl='" + targetAccessControl + "', entityType='" + entityType + "', accessControlAction='" + accessControlAction + "', states='" + states + "', search='" + search + "', abacRule='" + abacRule + "', whoSource='" + whoSource + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhoListFilter that = (AccessControlWhoListFilter) o;
    return Objects.equals(whoType, that.whoType) &&
        Objects.equals(targetUser, that.targetUser) &&
        Objects.equals(targetAccessControl, that.targetAccessControl) &&
        Objects.equals(entityType, that.entityType) &&
        Objects.equals(accessControlAction, that.accessControlAction) &&
        Objects.equals(states, that.states) &&
        Objects.equals(search, that.search) &&
        Objects.equals(abacRule, that.abacRule) &&
        Objects.equals(whoSource, that.whoSource);
  }

  @Override
  public int hashCode() {
    return Objects.hash(whoType, targetUser, targetAccessControl, entityType, accessControlAction, states, search, abacRule, whoSource);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * To only filter on either grants or promises.
     */
    private AccessWhoItemType whoType;

    /**
     * Only get the WHO item for a specific user.
     */
    private String targetUser;

    /**
     * Only get the WHO item for a specific access control.
     */
    private String targetAccessControl;

    /**
     * Only get WHO items with a specific type (User or AccessControl)
     */
    private EntityType entityType;

    /**
     * Only get AccessControl WHO items with this action (e.g. `GrantVariation` to list a role's variations). Deleted access controls are excluded when this filter is set. Only applicable to the non-unpacked who-list.
     */
    private AccessControlAction accessControlAction;

    /**
     * Only get AccessControl WHO items in one of these states. When omitted, members of every state are returned. Only applicable to the non-unpacked who-list.
     */
    private List<AccessControlState> states;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * Optional ABAC rule to filter the who-list on. Only applicable when requesting users who-list without unpacking
     */
    private String abacRule;

    /**
     * Narrow the list to WHO links provisioned by a specific source. Pass `Internal` to return only Raito-managed links, or `Scim` for SCIM-provisioned ones. Only applies when not unpacking.
     */
    private AccessWhoSource whoSource;

    public AccessControlWhoListFilter build() {
      AccessControlWhoListFilter result = new AccessControlWhoListFilter();
      result.whoType = this.whoType;
      result.targetUser = this.targetUser;
      result.targetAccessControl = this.targetAccessControl;
      result.entityType = this.entityType;
      result.accessControlAction = this.accessControlAction;
      result.states = this.states;
      result.search = this.search;
      result.abacRule = this.abacRule;
      result.whoSource = this.whoSource;
      return result;
    }

    /**
     * To only filter on either grants or promises.
     */
    public Builder whoType(AccessWhoItemType whoType) {
      this.whoType = whoType;
      return this;
    }

    /**
     * Only get the WHO item for a specific user.
     */
    public Builder targetUser(String targetUser) {
      this.targetUser = targetUser;
      return this;
    }

    /**
     * Only get the WHO item for a specific access control.
     */
    public Builder targetAccessControl(String targetAccessControl) {
      this.targetAccessControl = targetAccessControl;
      return this;
    }

    /**
     * Only get WHO items with a specific type (User or AccessControl)
     */
    public Builder entityType(EntityType entityType) {
      this.entityType = entityType;
      return this;
    }

    /**
     * Only get AccessControl WHO items with this action (e.g. `GrantVariation` to list a role's variations). Deleted access controls are excluded when this filter is set. Only applicable to the non-unpacked who-list.
     */
    public Builder accessControlAction(AccessControlAction accessControlAction) {
      this.accessControlAction = accessControlAction;
      return this;
    }

    /**
     * Only get AccessControl WHO items in one of these states. When omitted, members of every state are returned. Only applicable to the non-unpacked who-list.
     */
    public Builder states(List<AccessControlState> states) {
      this.states = states;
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
     * Optional ABAC rule to filter the who-list on. Only applicable when requesting users who-list without unpacking
     */
    public Builder abacRule(String abacRule) {
      this.abacRule = abacRule;
      return this;
    }

    /**
     * Narrow the list to WHO links provisioned by a specific source. Pass `Internal` to return only Raito-managed links, or `Scim` for SCIM-provisioned ones. Only applies when not unpacking.
     */
    public Builder whoSource(AccessWhoSource whoSource) {
      this.whoSource = whoSource;
      return this;
    }
  }
}
