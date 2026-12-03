package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents a single ABAC rule for the WHAT items of an access control.
 */
@Generated
public class WhatAbacRule {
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
   * Retrieves the scope Data Objects for a specific WHAT ABAC rule.
   */
  private DataObjectConnectionResult scope;

  /**
   * Per requested table, the direct children that made a `ContainsChild` / `ContainsChildWithTag` comparison of the rule match.
   * Take ids from `whatDataObjects(filter: {abacRule})`; a table the rule did not match gets an empty list. Comparisons under a `NOT` are ignored. At most one page of ids.
   */
  private List<WhatAbacMatchedColumns> matchedColumns;

  public WhatAbacRule() {
  }

  public WhatAbacRule(String id, List<String> doTypes, List<String> permissions,
      List<String> globalPermissions, AbacComparisonExpression rule, String ruleJson,
      DataObjectConnectionResult scope, List<WhatAbacMatchedColumns> matchedColumns) {
    this.id = id;
    this.doTypes = doTypes;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.rule = rule;
    this.ruleJson = ruleJson;
    this.scope = scope;
    this.matchedColumns = matchedColumns;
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
   * Retrieves the scope Data Objects for a specific WHAT ABAC rule.
   */
  public DataObjectConnectionResult getScope() {
    return scope;
  }

  public void setScope(DataObjectConnectionResult scope) {
    this.scope = scope;
  }

  /**
   * Per requested table, the direct children that made a `ContainsChild` / `ContainsChildWithTag` comparison of the rule match.
   * Take ids from `whatDataObjects(filter: {abacRule})`; a table the rule did not match gets an empty list. Comparisons under a `NOT` are ignored. At most one page of ids.
   */
  public List<WhatAbacMatchedColumns> getMatchedColumns() {
    return matchedColumns;
  }

  public void setMatchedColumns(List<WhatAbacMatchedColumns> matchedColumns) {
    this.matchedColumns = matchedColumns;
  }

  @Override
  public String toString() {
    return "WhatAbacRule{id='" + id + "', doTypes='" + doTypes + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', rule='" + rule + "', ruleJson='" + ruleJson + "', scope='" + scope + "', matchedColumns='" + matchedColumns + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhatAbacRule that = (WhatAbacRule) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(doTypes, that.doTypes) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(rule, that.rule) &&
        Objects.equals(ruleJson, that.ruleJson) &&
        Objects.equals(scope, that.scope) &&
        Objects.equals(matchedColumns, that.matchedColumns);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, doTypes, permissions, globalPermissions, rule, ruleJson, scope, matchedColumns);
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
     * Retrieves the scope Data Objects for a specific WHAT ABAC rule.
     */
    private DataObjectConnectionResult scope;

    /**
     * Per requested table, the direct children that made a `ContainsChild` / `ContainsChildWithTag` comparison of the rule match.
     * Take ids from `whatDataObjects(filter: {abacRule})`; a table the rule did not match gets an empty list. Comparisons under a `NOT` are ignored. At most one page of ids.
     */
    private List<WhatAbacMatchedColumns> matchedColumns;

    public WhatAbacRule build() {
      WhatAbacRule result = new WhatAbacRule();
      result.id = this.id;
      result.doTypes = this.doTypes;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.rule = this.rule;
      result.ruleJson = this.ruleJson;
      result.scope = this.scope;
      result.matchedColumns = this.matchedColumns;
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
     * Retrieves the scope Data Objects for a specific WHAT ABAC rule.
     */
    public Builder scope(DataObjectConnectionResult scope) {
      this.scope = scope;
      return this;
    }

    /**
     * Per requested table, the direct children that made a `ContainsChild` / `ContainsChildWithTag` comparison of the rule match.
     * Take ids from `whatDataObjects(filter: {abacRule})`; a table the rule did not match gets an empty list. Comparisons under a `NOT` are ignored. At most one page of ids.
     */
    public Builder matchedColumns(List<WhatAbacMatchedColumns> matchedColumns) {
      this.matchedColumns = matchedColumns;
      return this;
    }
  }
}
