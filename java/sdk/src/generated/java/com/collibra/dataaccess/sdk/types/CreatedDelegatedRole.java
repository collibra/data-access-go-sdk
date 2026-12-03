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
 * The role an agent holds on behalf of a user during one conversation.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class CreatedDelegatedRole implements CreateDelegatedRoleResult {
  /**
   * The conversation the role is for. Pass it to recompute and extend the role, or to delete it.
   */
  private String conversationId;

  /**
   * The access control of the delegated role.
   */
  private AccessControl accessControl;

  /**
   * The name of the role in each data source, for the agent to assume it, ordered by data source.
   */
  private List<DelegatedRoleName> roleNames;

  /**
   * When the agent loses the role.
   */
  private Instant expiresAt;

  /**
   * The data sources the role reaches but cannot be exported to, with the reason.
   */
  private List<DroppedDataSource> droppedDataSources;

  public CreatedDelegatedRole() {
  }

  public CreatedDelegatedRole(String conversationId, AccessControl accessControl,
      List<DelegatedRoleName> roleNames, Instant expiresAt,
      List<DroppedDataSource> droppedDataSources) {
    this.conversationId = conversationId;
    this.accessControl = accessControl;
    this.roleNames = roleNames;
    this.expiresAt = expiresAt;
    this.droppedDataSources = droppedDataSources;
  }

  /**
   * The conversation the role is for. Pass it to recompute and extend the role, or to delete it.
   */
  public String getConversationId() {
    return conversationId;
  }

  public void setConversationId(String conversationId) {
    this.conversationId = conversationId;
  }

  /**
   * The access control of the delegated role.
   */
  public AccessControl getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(AccessControl accessControl) {
    this.accessControl = accessControl;
  }

  /**
   * The name of the role in each data source, for the agent to assume it, ordered by data source.
   */
  public List<DelegatedRoleName> getRoleNames() {
    return roleNames;
  }

  public void setRoleNames(List<DelegatedRoleName> roleNames) {
    this.roleNames = roleNames;
  }

  /**
   * When the agent loses the role.
   */
  public Instant getExpiresAt() {
    return expiresAt;
  }

  public void setExpiresAt(Instant expiresAt) {
    this.expiresAt = expiresAt;
  }

  /**
   * The data sources the role reaches but cannot be exported to, with the reason.
   */
  public List<DroppedDataSource> getDroppedDataSources() {
    return droppedDataSources;
  }

  public void setDroppedDataSources(List<DroppedDataSource> droppedDataSources) {
    this.droppedDataSources = droppedDataSources;
  }

  @Override
  public String toString() {
    return "CreatedDelegatedRole{conversationId='" + conversationId + "', accessControl='" + accessControl + "', roleNames='" + roleNames + "', expiresAt='" + expiresAt + "', droppedDataSources='" + droppedDataSources + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CreatedDelegatedRole that = (CreatedDelegatedRole) o;
    return Objects.equals(conversationId, that.conversationId) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(roleNames, that.roleNames) &&
        Objects.equals(expiresAt, that.expiresAt) &&
        Objects.equals(droppedDataSources, that.droppedDataSources);
  }

  @Override
  public int hashCode() {
    return Objects.hash(conversationId, accessControl, roleNames, expiresAt, droppedDataSources);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The conversation the role is for. Pass it to recompute and extend the role, or to delete it.
     */
    private String conversationId;

    /**
     * The access control of the delegated role.
     */
    private AccessControl accessControl;

    /**
     * The name of the role in each data source, for the agent to assume it, ordered by data source.
     */
    private List<DelegatedRoleName> roleNames;

    /**
     * When the agent loses the role.
     */
    private Instant expiresAt;

    /**
     * The data sources the role reaches but cannot be exported to, with the reason.
     */
    private List<DroppedDataSource> droppedDataSources;

    public CreatedDelegatedRole build() {
      CreatedDelegatedRole result = new CreatedDelegatedRole();
      result.conversationId = this.conversationId;
      result.accessControl = this.accessControl;
      result.roleNames = this.roleNames;
      result.expiresAt = this.expiresAt;
      result.droppedDataSources = this.droppedDataSources;
      return result;
    }

    /**
     * The conversation the role is for. Pass it to recompute and extend the role, or to delete it.
     */
    public Builder conversationId(String conversationId) {
      this.conversationId = conversationId;
      return this;
    }

    /**
     * The access control of the delegated role.
     */
    public Builder accessControl(AccessControl accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The name of the role in each data source, for the agent to assume it, ordered by data source.
     */
    public Builder roleNames(List<DelegatedRoleName> roleNames) {
      this.roleNames = roleNames;
      return this;
    }

    /**
     * When the agent loses the role.
     */
    public Builder expiresAt(Instant expiresAt) {
      this.expiresAt = expiresAt;
      return this;
    }

    /**
     * The data sources the role reaches but cannot be exported to, with the reason.
     */
    public Builder droppedDataSources(List<DroppedDataSource> droppedDataSources) {
      this.droppedDataSources = droppedDataSources;
      return this;
    }
  }
}
