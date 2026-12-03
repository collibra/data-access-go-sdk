package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object for creating and updating WHO ABAC rules in an access control.
 */
@Generated
public class WhoAbacRuleInput {
  /**
   * The optional ID of the ABAC rule to create or update. If not specified a new ID will be generated.
   */
  private String id;

  /**
   * The actual boolean expression to define which users to match.
   */
  private AbacComparisonExpressionInput rule;

  /**
   * Defines if the users that are matched by this ABAC rule will get the access granted directly or as a promise (pre-approval).
   */
  private AccessWhoItemType type;

  /**
   * In case `type=whoPromise`, this indicates for how long the promise will provide access when requested.
   */
  private Long promiseDuration;

  public WhoAbacRuleInput() {
  }

  public WhoAbacRuleInput(String id, AbacComparisonExpressionInput rule, AccessWhoItemType type,
      Long promiseDuration) {
    this.id = id;
    this.rule = rule;
    this.type = type;
    this.promiseDuration = promiseDuration;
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
   * The actual boolean expression to define which users to match.
   */
  public AbacComparisonExpressionInput getRule() {
    return rule;
  }

  public void setRule(AbacComparisonExpressionInput rule) {
    this.rule = rule;
  }

  /**
   * Defines if the users that are matched by this ABAC rule will get the access granted directly or as a promise (pre-approval).
   */
  public AccessWhoItemType getType() {
    return type;
  }

  public void setType(AccessWhoItemType type) {
    this.type = type;
  }

  /**
   * In case `type=whoPromise`, this indicates for how long the promise will provide access when requested.
   */
  public Long getPromiseDuration() {
    return promiseDuration;
  }

  public void setPromiseDuration(Long promiseDuration) {
    this.promiseDuration = promiseDuration;
  }

  @Override
  public String toString() {
    return "WhoAbacRuleInput{id='" + id + "', rule='" + rule + "', type='" + type + "', promiseDuration='" + promiseDuration + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhoAbacRuleInput that = (WhoAbacRuleInput) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(rule, that.rule) &&
        Objects.equals(type, that.type) &&
        Objects.equals(promiseDuration, that.promiseDuration);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, rule, type, promiseDuration);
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
     * The actual boolean expression to define which users to match.
     */
    private AbacComparisonExpressionInput rule;

    /**
     * Defines if the users that are matched by this ABAC rule will get the access granted directly or as a promise (pre-approval).
     */
    private AccessWhoItemType type;

    /**
     * In case `type=whoPromise`, this indicates for how long the promise will provide access when requested.
     */
    private Long promiseDuration;

    public WhoAbacRuleInput build() {
      WhoAbacRuleInput result = new WhoAbacRuleInput();
      result.id = this.id;
      result.rule = this.rule;
      result.type = this.type;
      result.promiseDuration = this.promiseDuration;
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
     * The actual boolean expression to define which users to match.
     */
    public Builder rule(AbacComparisonExpressionInput rule) {
      this.rule = rule;
      return this;
    }

    /**
     * Defines if the users that are matched by this ABAC rule will get the access granted directly or as a promise (pre-approval).
     */
    public Builder type(AccessWhoItemType type) {
      this.type = type;
      return this;
    }

    /**
     * In case `type=whoPromise`, this indicates for how long the promise will provide access when requested.
     */
    public Builder promiseDuration(Long promiseDuration) {
      this.promiseDuration = promiseDuration;
      return this;
    }
  }
}
