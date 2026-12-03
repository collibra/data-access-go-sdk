package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents a single WHAT ABAC rule as it was at a specific point in time in the audit history.
 */
@Generated
public class AuditWhatAbacRule {
  private String id;

  /**
   * The data object types that this ABAC rule applies to.
   */
  private List<String> doTypes;

  /**
   * The permissions the data objects from this ABAC rule will receive.
   */
  private List<String> permissions;

  /**
   * The global permissions the data objects from this ABAC rule will receive.
   */
  private List<String> globalPermissions;

  /**
   * The boolean expression defining the ABAC rule.
   */
  private AbacComparisonExpression rule;

  private String ruleJson;

  /**
   * The scope Data Objects for this WHAT ABAC rule as they were at this point in time.
   */
  private List<DataObjectResult> scope;

  public AuditWhatAbacRule() {
  }

  public AuditWhatAbacRule(String id, List<String> doTypes, List<String> permissions,
      List<String> globalPermissions, AbacComparisonExpression rule, String ruleJson,
      List<DataObjectResult> scope) {
    this.id = id;
    this.doTypes = doTypes;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.rule = rule;
    this.ruleJson = ruleJson;
    this.scope = scope;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The data object types that this ABAC rule applies to.
   */
  public List<String> getDoTypes() {
    return doTypes;
  }

  public void setDoTypes(List<String> doTypes) {
    this.doTypes = doTypes;
  }

  /**
   * The permissions the data objects from this ABAC rule will receive.
   */
  public List<String> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<String> permissions) {
    this.permissions = permissions;
  }

  /**
   * The global permissions the data objects from this ABAC rule will receive.
   */
  public List<String> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<String> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  /**
   * The boolean expression defining the ABAC rule.
   */
  public AbacComparisonExpression getRule() {
    return rule;
  }

  public void setRule(AbacComparisonExpression rule) {
    this.rule = rule;
  }

  public String getRuleJson() {
    return ruleJson;
  }

  public void setRuleJson(String ruleJson) {
    this.ruleJson = ruleJson;
  }

  /**
   * The scope Data Objects for this WHAT ABAC rule as they were at this point in time.
   */
  public List<DataObjectResult> getScope() {
    return scope;
  }

  public void setScope(List<DataObjectResult> scope) {
    this.scope = scope;
  }

  @Override
  public String toString() {
    return "AuditWhatAbacRule{id='" + id + "', doTypes='" + doTypes + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', rule='" + rule + "', ruleJson='" + ruleJson + "', scope='" + scope + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AuditWhatAbacRule that = (AuditWhatAbacRule) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(doTypes, that.doTypes) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(rule, that.rule) &&
        Objects.equals(ruleJson, that.ruleJson) &&
        Objects.equals(scope, that.scope);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, doTypes, permissions, globalPermissions, rule, ruleJson, scope);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    /**
     * The data object types that this ABAC rule applies to.
     */
    private List<String> doTypes;

    /**
     * The permissions the data objects from this ABAC rule will receive.
     */
    private List<String> permissions;

    /**
     * The global permissions the data objects from this ABAC rule will receive.
     */
    private List<String> globalPermissions;

    /**
     * The boolean expression defining the ABAC rule.
     */
    private AbacComparisonExpression rule;

    private String ruleJson;

    /**
     * The scope Data Objects for this WHAT ABAC rule as they were at this point in time.
     */
    private List<DataObjectResult> scope;

    public AuditWhatAbacRule build() {
      AuditWhatAbacRule result = new AuditWhatAbacRule();
      result.id = this.id;
      result.doTypes = this.doTypes;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.rule = this.rule;
      result.ruleJson = this.ruleJson;
      result.scope = this.scope;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The data object types that this ABAC rule applies to.
     */
    public Builder doTypes(List<String> doTypes) {
      this.doTypes = doTypes;
      return this;
    }

    /**
     * The permissions the data objects from this ABAC rule will receive.
     */
    public Builder permissions(List<String> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The global permissions the data objects from this ABAC rule will receive.
     */
    public Builder globalPermissions(List<String> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    /**
     * The boolean expression defining the ABAC rule.
     */
    public Builder rule(AbacComparisonExpression rule) {
      this.rule = rule;
      return this;
    }

    public Builder ruleJson(String ruleJson) {
      this.ruleJson = ruleJson;
      return this;
    }

    /**
     * The scope Data Objects for this WHAT ABAC rule as they were at this point in time.
     */
    public Builder scope(List<DataObjectResult> scope) {
      this.scope = scope;
      return this;
    }
  }
}
