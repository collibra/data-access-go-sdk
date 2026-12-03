package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object selecting the WHO parts to copy when duplicating an access control.
 */
@Generated
public class DuplicateAccessControlWhoInput {
  /**
   * Copy the users in the WHO.
   */
  private boolean identities = false;

  /**
   * Copy the groups in the WHO.
   */
  private boolean groups = false;

  /**
   * Copy the WHO ABAC rules.
   */
  private boolean whoDynamicRule = false;

  /**
   * Copy the roles in the WHO.
   */
  private boolean roles = false;

  public DuplicateAccessControlWhoInput() {
  }

  public DuplicateAccessControlWhoInput(boolean identities, boolean groups, boolean whoDynamicRule,
      boolean roles) {
    this.identities = identities;
    this.groups = groups;
    this.whoDynamicRule = whoDynamicRule;
    this.roles = roles;
  }

  /**
   * Copy the users in the WHO.
   */
  public boolean getIdentities() {
    return identities;
  }

  public void setIdentities(boolean identities) {
    this.identities = identities;
  }

  /**
   * Copy the groups in the WHO.
   */
  public boolean getGroups() {
    return groups;
  }

  public void setGroups(boolean groups) {
    this.groups = groups;
  }

  /**
   * Copy the WHO ABAC rules.
   */
  public boolean getWhoDynamicRule() {
    return whoDynamicRule;
  }

  public void setWhoDynamicRule(boolean whoDynamicRule) {
    this.whoDynamicRule = whoDynamicRule;
  }

  /**
   * Copy the roles in the WHO.
   */
  public boolean getRoles() {
    return roles;
  }

  public void setRoles(boolean roles) {
    this.roles = roles;
  }

  @Override
  public String toString() {
    return "DuplicateAccessControlWhoInput{identities='" + identities + "', groups='" + groups + "', whoDynamicRule='" + whoDynamicRule + "', roles='" + roles + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DuplicateAccessControlWhoInput that = (DuplicateAccessControlWhoInput) o;
    return identities == that.identities &&
        groups == that.groups &&
        whoDynamicRule == that.whoDynamicRule &&
        roles == that.roles;
  }

  @Override
  public int hashCode() {
    return Objects.hash(identities, groups, whoDynamicRule, roles);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Copy the users in the WHO.
     */
    private boolean identities = false;

    /**
     * Copy the groups in the WHO.
     */
    private boolean groups = false;

    /**
     * Copy the WHO ABAC rules.
     */
    private boolean whoDynamicRule = false;

    /**
     * Copy the roles in the WHO.
     */
    private boolean roles = false;

    public DuplicateAccessControlWhoInput build() {
      DuplicateAccessControlWhoInput result = new DuplicateAccessControlWhoInput();
      result.identities = this.identities;
      result.groups = this.groups;
      result.whoDynamicRule = this.whoDynamicRule;
      result.roles = this.roles;
      return result;
    }

    /**
     * Copy the users in the WHO.
     */
    public Builder identities(boolean identities) {
      this.identities = identities;
      return this;
    }

    /**
     * Copy the groups in the WHO.
     */
    public Builder groups(boolean groups) {
      this.groups = groups;
      return this;
    }

    /**
     * Copy the WHO ABAC rules.
     */
    public Builder whoDynamicRule(boolean whoDynamicRule) {
      this.whoDynamicRule = whoDynamicRule;
      return this;
    }

    /**
     * Copy the roles in the WHO.
     */
    public Builder roles(boolean roles) {
      this.roles = roles;
      return this;
    }
  }
}
