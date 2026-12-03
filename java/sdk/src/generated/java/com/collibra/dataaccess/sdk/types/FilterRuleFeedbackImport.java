package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class FilterRuleFeedbackImport {
  private String ruleId;

  private String actualName;

  private String externalId;

  private AccessControlFeedbackState state;

  /**
   * Diff-based alternative to `state`. Ignored when `state` is also set.
   */
  private AccessControlWhoFeedbackDelta whoDelta;

  public FilterRuleFeedbackImport() {
  }

  public FilterRuleFeedbackImport(String ruleId, String actualName, String externalId,
      AccessControlFeedbackState state, AccessControlWhoFeedbackDelta whoDelta) {
    this.ruleId = ruleId;
    this.actualName = actualName;
    this.externalId = externalId;
    this.state = state;
    this.whoDelta = whoDelta;
  }

  public String getRuleId() {
    return ruleId;
  }

  public void setRuleId(String ruleId) {
    this.ruleId = ruleId;
  }

  public String getActualName() {
    return actualName;
  }

  public void setActualName(String actualName) {
    this.actualName = actualName;
  }

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  public AccessControlFeedbackState getState() {
    return state;
  }

  public void setState(AccessControlFeedbackState state) {
    this.state = state;
  }

  /**
   * Diff-based alternative to `state`. Ignored when `state` is also set.
   */
  public AccessControlWhoFeedbackDelta getWhoDelta() {
    return whoDelta;
  }

  public void setWhoDelta(AccessControlWhoFeedbackDelta whoDelta) {
    this.whoDelta = whoDelta;
  }

  @Override
  public String toString() {
    return "FilterRuleFeedbackImport{ruleId='" + ruleId + "', actualName='" + actualName + "', externalId='" + externalId + "', state='" + state + "', whoDelta='" + whoDelta + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    FilterRuleFeedbackImport that = (FilterRuleFeedbackImport) o;
    return Objects.equals(ruleId, that.ruleId) &&
        Objects.equals(actualName, that.actualName) &&
        Objects.equals(externalId, that.externalId) &&
        Objects.equals(state, that.state) &&
        Objects.equals(whoDelta, that.whoDelta);
  }

  @Override
  public int hashCode() {
    return Objects.hash(ruleId, actualName, externalId, state, whoDelta);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String ruleId;

    private String actualName;

    private String externalId;

    private AccessControlFeedbackState state;

    /**
     * Diff-based alternative to `state`. Ignored when `state` is also set.
     */
    private AccessControlWhoFeedbackDelta whoDelta;

    public FilterRuleFeedbackImport build() {
      FilterRuleFeedbackImport result = new FilterRuleFeedbackImport();
      result.ruleId = this.ruleId;
      result.actualName = this.actualName;
      result.externalId = this.externalId;
      result.state = this.state;
      result.whoDelta = this.whoDelta;
      return result;
    }

    public Builder ruleId(String ruleId) {
      this.ruleId = ruleId;
      return this;
    }

    public Builder actualName(String actualName) {
      this.actualName = actualName;
      return this;
    }

    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }

    public Builder state(AccessControlFeedbackState state) {
      this.state = state;
      return this;
    }

    /**
     * Diff-based alternative to `state`. Ignored when `state` is also set.
     */
    public Builder whoDelta(AccessControlWhoFeedbackDelta whoDelta) {
      this.whoDelta = whoDelta;
      return this;
    }
  }
}
