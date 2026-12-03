package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a single WHO ABAC rule as it was at a specific point in time in the audit history.
 */
@Generated
public class AuditWhoAbacRule {
  private String id;

  /**
   * The boolean expression defining the ABAC rule.
   */
  private AbacComparisonExpression rule;

  private String ruleJson;

  /**
   * Determines whether the users from this ABAC rule will get access granted directly or only a promise (pre-approval).
   */
  private AccessWhoItemType type;

  /**
   * In case `type=WhoPromise`, this indicates the duration of the promise.
   */
  private Long promiseDuration;

  public AuditWhoAbacRule() {
  }

  public AuditWhoAbacRule(String id, AbacComparisonExpression rule, String ruleJson,
      AccessWhoItemType type, Long promiseDuration) {
    this.id = id;
    this.rule = rule;
    this.ruleJson = ruleJson;
    this.type = type;
    this.promiseDuration = promiseDuration;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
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
   * Determines whether the users from this ABAC rule will get access granted directly or only a promise (pre-approval).
   */
  public AccessWhoItemType getType() {
    return type;
  }

  public void setType(AccessWhoItemType type) {
    this.type = type;
  }

  /**
   * In case `type=WhoPromise`, this indicates the duration of the promise.
   */
  public Long getPromiseDuration() {
    return promiseDuration;
  }

  public void setPromiseDuration(Long promiseDuration) {
    this.promiseDuration = promiseDuration;
  }

  @Override
  public String toString() {
    return "AuditWhoAbacRule{id='" + id + "', rule='" + rule + "', ruleJson='" + ruleJson + "', type='" + type + "', promiseDuration='" + promiseDuration + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AuditWhoAbacRule that = (AuditWhoAbacRule) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(rule, that.rule) &&
        Objects.equals(ruleJson, that.ruleJson) &&
        Objects.equals(type, that.type) &&
        Objects.equals(promiseDuration, that.promiseDuration);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, rule, ruleJson, type, promiseDuration);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    /**
     * The boolean expression defining the ABAC rule.
     */
    private AbacComparisonExpression rule;

    private String ruleJson;

    /**
     * Determines whether the users from this ABAC rule will get access granted directly or only a promise (pre-approval).
     */
    private AccessWhoItemType type;

    /**
     * In case `type=WhoPromise`, this indicates the duration of the promise.
     */
    private Long promiseDuration;

    public AuditWhoAbacRule build() {
      AuditWhoAbacRule result = new AuditWhoAbacRule();
      result.id = this.id;
      result.rule = this.rule;
      result.ruleJson = this.ruleJson;
      result.type = this.type;
      result.promiseDuration = this.promiseDuration;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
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
     * Determines whether the users from this ABAC rule will get access granted directly or only a promise (pre-approval).
     */
    public Builder type(AccessWhoItemType type) {
      this.type = type;
      return this;
    }

    /**
     * In case `type=WhoPromise`, this indicates the duration of the promise.
     */
    public Builder promiseDuration(Long promiseDuration) {
      this.promiseDuration = promiseDuration;
      return this;
    }
  }
}
