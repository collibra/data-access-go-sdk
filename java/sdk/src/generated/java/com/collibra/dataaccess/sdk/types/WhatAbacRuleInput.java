package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object for creating and updating WHAT ABAC rules in an access control.
 */
@Generated
public class WhatAbacRuleInput {
  /**
   * The optional ID of the ABAC rule to create or update. If not specified a new ID will be generated.
   */
  private String id;

  /**
   * The data object types that will be matched by this ABAC rule.
   */
  private List<String> doTypes;

  /**
   * In case of a grant, the permissions that will be granted on the data objects matching the ABAC rule.
   */
  private List<String> permissions;

  /**
   * In case of a grant, the global permissions that will be granted on the data objects matching the ABAC rule.
   */
  private List<String> globalPermissions;

  /**
   * The list of data objects in which this ABAC rule will apply. Only descendants of these data objects will be considered.
   */
  private List<String> scope;

  /**
   * The actual boolean expression to define which data objects to match.
   */
  private AbacComparisonExpressionInput rule;

  public WhatAbacRuleInput() {
  }

  public WhatAbacRuleInput(String id, List<String> doTypes, List<String> permissions,
      List<String> globalPermissions, List<String> scope, AbacComparisonExpressionInput rule) {
    this.id = id;
    this.doTypes = doTypes;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.scope = scope;
    this.rule = rule;
  }

  /**
   * The optional ID of the ABAC rule to create or update. If not specified a new ID will be generated.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The data object types that will be matched by this ABAC rule.
   */
  public List<String> getDoTypes() {
    return doTypes;
  }

  public void setDoTypes(List<String> doTypes) {
    this.doTypes = doTypes;
  }

  /**
   * In case of a grant, the permissions that will be granted on the data objects matching the ABAC rule.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * In case of a grant, the global permissions that will be granted on the data objects matching the ABAC rule.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  /**
   * The list of data objects in which this ABAC rule will apply. Only descendants of these data objects will be considered.
   */
  public List<String> getScope() {
    return scope;
  }

  public void setScope(List<String> scope) {
    this.scope = scope;
  }

  /**
   * The actual boolean expression to define which data objects to match.
   */
  public AbacComparisonExpressionInput getRule() {
    return rule;
  }

  public void setRule(AbacComparisonExpressionInput rule) {
    this.rule = rule;
  }

  @Override
  public String toString() {
    return "WhatAbacRuleInput{id='" + id + "', doTypes='" + doTypes + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', scope='" + scope + "', rule='" + rule + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhatAbacRuleInput that = (WhatAbacRuleInput) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(doTypes, that.doTypes) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(scope, that.scope) &&
        Objects.equals(rule, that.rule);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, doTypes, permissions, globalPermissions, scope, rule);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The optional ID of the ABAC rule to create or update. If not specified a new ID will be generated.
     */
    private String id;

    /**
     * The data object types that will be matched by this ABAC rule.
     */
    private List<String> doTypes;

    /**
     * In case of a grant, the permissions that will be granted on the data objects matching the ABAC rule.
     */
    private List<String> permissions;

    /**
     * In case of a grant, the global permissions that will be granted on the data objects matching the ABAC rule.
     */
    private List<String> globalPermissions;

    /**
     * The list of data objects in which this ABAC rule will apply. Only descendants of these data objects will be considered.
     */
    private List<String> scope;

    /**
     * The actual boolean expression to define which data objects to match.
     */
    private AbacComparisonExpressionInput rule;

    public WhatAbacRuleInput build() {
      WhatAbacRuleInput result = new WhatAbacRuleInput();
      result.id = this.id;
      result.doTypes = this.doTypes;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.scope = this.scope;
      result.rule = this.rule;
      return result;
    }

    /**
     * The optional ID of the ABAC rule to create or update. If not specified a new ID will be generated.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The data object types that will be matched by this ABAC rule.
     */
    public Builder doTypes(List<String> doTypes) {
      this.doTypes = doTypes;
      return this;
    }

    /**
     * In case of a grant, the permissions that will be granted on the data objects matching the ABAC rule.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * In case of a grant, the global permissions that will be granted on the data objects matching the ABAC rule.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    /**
     * The list of data objects in which this ABAC rule will apply. Only descendants of these data objects will be considered.
     */
    public Builder scope(List<String> scope) {
      this.scope = scope;
      return this;
    }

    /**
     * The actual boolean expression to define which data objects to match.
     */
    public Builder rule(AbacComparisonExpressionInput rule) {
      this.rule = rule;
      return this;
    }
  }
}
