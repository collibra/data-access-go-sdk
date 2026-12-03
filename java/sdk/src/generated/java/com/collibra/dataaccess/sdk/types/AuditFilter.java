package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Defines the filter options for the audit log.
 */
@Generated
public class AuditFilter {
  private String revisionUserId;

  private UserType userType;

  private Boolean agentInteractions;

  private Boolean cliInteractions;

  private Boolean internalInteractions;

  private Instant before;

  private Instant after;

  public AuditFilter() {
  }

  public AuditFilter(String revisionUserId, UserType userType, Boolean agentInteractions,
      Boolean cliInteractions, Boolean internalInteractions, Instant before, Instant after) {
    this.revisionUserId = revisionUserId;
    this.userType = userType;
    this.agentInteractions = agentInteractions;
    this.cliInteractions = cliInteractions;
    this.internalInteractions = internalInteractions;
    this.before = before;
    this.after = after;
  }

  public String getRevisionUserId() {
    return revisionUserId;
  }

  public void setRevisionUserId(String revisionUserId) {
    this.revisionUserId = revisionUserId;
  }

  public UserType getUserType() {
    return userType;
  }

  public void setUserType(UserType userType) {
    this.userType = userType;
  }

  public Boolean getAgentInteractions() {
    return agentInteractions;
  }

  public void setAgentInteractions(Boolean agentInteractions) {
    this.agentInteractions = agentInteractions;
  }

  public Boolean getCliInteractions() {
    return cliInteractions;
  }

  public void setCliInteractions(Boolean cliInteractions) {
    this.cliInteractions = cliInteractions;
  }

  public Boolean getInternalInteractions() {
    return internalInteractions;
  }

  public void setInternalInteractions(Boolean internalInteractions) {
    this.internalInteractions = internalInteractions;
  }

  public Instant getBefore() {
    return before;
  }

  public void setBefore(Instant before) {
    this.before = before;
  }

  public Instant getAfter() {
    return after;
  }

  public void setAfter(Instant after) {
    this.after = after;
  }

  @Override
  public String toString() {
    return "AuditFilter{revisionUserId='" + revisionUserId + "', userType='" + userType + "', agentInteractions='" + agentInteractions + "', cliInteractions='" + cliInteractions + "', internalInteractions='" + internalInteractions + "', before='" + before + "', after='" + after + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AuditFilter that = (AuditFilter) o;
    return Objects.equals(revisionUserId, that.revisionUserId) &&
        Objects.equals(userType, that.userType) &&
        Objects.equals(agentInteractions, that.agentInteractions) &&
        Objects.equals(cliInteractions, that.cliInteractions) &&
        Objects.equals(internalInteractions, that.internalInteractions) &&
        Objects.equals(before, that.before) &&
        Objects.equals(after, that.after);
  }

  @Override
  public int hashCode() {
    return Objects.hash(revisionUserId, userType, agentInteractions, cliInteractions, internalInteractions, before, after);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String revisionUserId;

    private UserType userType;

    private Boolean agentInteractions;

    private Boolean cliInteractions;

    private Boolean internalInteractions;

    private Instant before;

    private Instant after;

    public AuditFilter build() {
      AuditFilter result = new AuditFilter();
      result.revisionUserId = this.revisionUserId;
      result.userType = this.userType;
      result.agentInteractions = this.agentInteractions;
      result.cliInteractions = this.cliInteractions;
      result.internalInteractions = this.internalInteractions;
      result.before = this.before;
      result.after = this.after;
      return result;
    }

    public Builder revisionUserId(String revisionUserId) {
      this.revisionUserId = revisionUserId;
      return this;
    }

    public Builder userType(UserType userType) {
      this.userType = userType;
      return this;
    }

    public Builder agentInteractions(Boolean agentInteractions) {
      this.agentInteractions = agentInteractions;
      return this;
    }

    public Builder cliInteractions(Boolean cliInteractions) {
      this.cliInteractions = cliInteractions;
      return this;
    }

    public Builder internalInteractions(Boolean internalInteractions) {
      this.internalInteractions = internalInteractions;
      return this;
    }

    public Builder before(Instant before) {
      this.before = before;
      return this;
    }

    public Builder after(Instant after) {
      this.after = after;
      return this;
    }
  }
}
