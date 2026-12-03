package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Used to filter audit log items.
 */
@Generated
public class AccessControlAuditFilter {
  /**
   * If true, also changes to owner assignments are included.
   */
  private Boolean includeOwnerChanges;

  /**
   * If true, also changes to associated filter rules are included (only applicable for Filter action).
   */
  private boolean includeFilterRuleChanges = false;

  /**
   * Filter only on changes done by a certain user.
   */
  private String revisionUserId;

  /**
   * Only show changes done by either human or machine users.
   */
  private UserType userType;

  /**
   * Only show changes done by agent interactions (updates from a sync)
   */
  private Boolean agentInteractions;

  /**
   * Only show changes done by agent interactions (updates from a sync)
   */
  private Boolean cliInteractions;

  /**
   * Only show changes before the given date.
   */
  private Instant before;

  /**
   * Only show changes after the given date.
   */
  private Instant after;

  public AccessControlAuditFilter() {
  }

  public AccessControlAuditFilter(Boolean includeOwnerChanges, boolean includeFilterRuleChanges,
      String revisionUserId, UserType userType, Boolean agentInteractions, Boolean cliInteractions,
      Instant before, Instant after) {
    this.includeOwnerChanges = includeOwnerChanges;
    this.includeFilterRuleChanges = includeFilterRuleChanges;
    this.revisionUserId = revisionUserId;
    this.userType = userType;
    this.agentInteractions = agentInteractions;
    this.cliInteractions = cliInteractions;
    this.before = before;
    this.after = after;
  }

  /**
   * If true, also changes to owner assignments are included.
   */
  public Boolean getIncludeOwnerChanges() {
    return includeOwnerChanges;
  }

  public void setIncludeOwnerChanges(Boolean includeOwnerChanges) {
    this.includeOwnerChanges = includeOwnerChanges;
  }

  /**
   * If true, also changes to associated filter rules are included (only applicable for Filter action).
   */
  public boolean getIncludeFilterRuleChanges() {
    return includeFilterRuleChanges;
  }

  public void setIncludeFilterRuleChanges(boolean includeFilterRuleChanges) {
    this.includeFilterRuleChanges = includeFilterRuleChanges;
  }

  /**
   * Filter only on changes done by a certain user.
   */
  public String getRevisionUserId() {
    return revisionUserId;
  }

  public void setRevisionUserId(String revisionUserId) {
    this.revisionUserId = revisionUserId;
  }

  /**
   * Only show changes done by either human or machine users.
   */
  public UserType getUserType() {
    return userType;
  }

  public void setUserType(UserType userType) {
    this.userType = userType;
  }

  /**
   * Only show changes done by agent interactions (updates from a sync)
   */
  public Boolean getAgentInteractions() {
    return agentInteractions;
  }

  public void setAgentInteractions(Boolean agentInteractions) {
    this.agentInteractions = agentInteractions;
  }

  /**
   * Only show changes done by agent interactions (updates from a sync)
   */
  public Boolean getCliInteractions() {
    return cliInteractions;
  }

  public void setCliInteractions(Boolean cliInteractions) {
    this.cliInteractions = cliInteractions;
  }

  /**
   * Only show changes before the given date.
   */
  public Instant getBefore() {
    return before;
  }

  public void setBefore(Instant before) {
    this.before = before;
  }

  /**
   * Only show changes after the given date.
   */
  public Instant getAfter() {
    return after;
  }

  public void setAfter(Instant after) {
    this.after = after;
  }

  @Override
  public String toString() {
    return "AccessControlAuditFilter{includeOwnerChanges='" + includeOwnerChanges + "', includeFilterRuleChanges='" + includeFilterRuleChanges + "', revisionUserId='" + revisionUserId + "', userType='" + userType + "', agentInteractions='" + agentInteractions + "', cliInteractions='" + cliInteractions + "', before='" + before + "', after='" + after + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlAuditFilter that = (AccessControlAuditFilter) o;
    return Objects.equals(includeOwnerChanges, that.includeOwnerChanges) &&
        includeFilterRuleChanges == that.includeFilterRuleChanges &&
        Objects.equals(revisionUserId, that.revisionUserId) &&
        Objects.equals(userType, that.userType) &&
        Objects.equals(agentInteractions, that.agentInteractions) &&
        Objects.equals(cliInteractions, that.cliInteractions) &&
        Objects.equals(before, that.before) &&
        Objects.equals(after, that.after);
  }

  @Override
  public int hashCode() {
    return Objects.hash(includeOwnerChanges, includeFilterRuleChanges, revisionUserId, userType, agentInteractions, cliInteractions, before, after);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * If true, also changes to owner assignments are included.
     */
    private Boolean includeOwnerChanges;

    /**
     * If true, also changes to associated filter rules are included (only applicable for Filter action).
     */
    private boolean includeFilterRuleChanges = false;

    /**
     * Filter only on changes done by a certain user.
     */
    private String revisionUserId;

    /**
     * Only show changes done by either human or machine users.
     */
    private UserType userType;

    /**
     * Only show changes done by agent interactions (updates from a sync)
     */
    private Boolean agentInteractions;

    /**
     * Only show changes done by agent interactions (updates from a sync)
     */
    private Boolean cliInteractions;

    /**
     * Only show changes before the given date.
     */
    private Instant before;

    /**
     * Only show changes after the given date.
     */
    private Instant after;

    public AccessControlAuditFilter build() {
      AccessControlAuditFilter result = new AccessControlAuditFilter();
      result.includeOwnerChanges = this.includeOwnerChanges;
      result.includeFilterRuleChanges = this.includeFilterRuleChanges;
      result.revisionUserId = this.revisionUserId;
      result.userType = this.userType;
      result.agentInteractions = this.agentInteractions;
      result.cliInteractions = this.cliInteractions;
      result.before = this.before;
      result.after = this.after;
      return result;
    }

    /**
     * If true, also changes to owner assignments are included.
     */
    public Builder includeOwnerChanges(Boolean includeOwnerChanges) {
      this.includeOwnerChanges = includeOwnerChanges;
      return this;
    }

    /**
     * If true, also changes to associated filter rules are included (only applicable for Filter action).
     */
    public Builder includeFilterRuleChanges(boolean includeFilterRuleChanges) {
      this.includeFilterRuleChanges = includeFilterRuleChanges;
      return this;
    }

    /**
     * Filter only on changes done by a certain user.
     */
    public Builder revisionUserId(String revisionUserId) {
      this.revisionUserId = revisionUserId;
      return this;
    }

    /**
     * Only show changes done by either human or machine users.
     */
    public Builder userType(UserType userType) {
      this.userType = userType;
      return this;
    }

    /**
     * Only show changes done by agent interactions (updates from a sync)
     */
    public Builder agentInteractions(Boolean agentInteractions) {
      this.agentInteractions = agentInteractions;
      return this;
    }

    /**
     * Only show changes done by agent interactions (updates from a sync)
     */
    public Builder cliInteractions(Boolean cliInteractions) {
      this.cliInteractions = cliInteractions;
      return this;
    }

    /**
     * Only show changes before the given date.
     */
    public Builder before(Instant before) {
      this.before = before;
      return this;
    }

    /**
     * Only show changes after the given date.
     */
    public Builder after(Instant after) {
      this.after = after;
      return this;
    }
  }
}
