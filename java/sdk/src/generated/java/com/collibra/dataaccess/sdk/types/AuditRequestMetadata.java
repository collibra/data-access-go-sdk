package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents general meta data about the audit log item.
 */
@Generated
public class AuditRequestMetadata {
  /**
   * The type of interaction that triggered the change.
   */
  private RequestInteractionType interactionType;

  /**
   * The optional job in which this change happened.
   */
  private JobResult job;

  /**
   * The source of the change.
   */
  private ActionSource actionSource;

  public AuditRequestMetadata() {
  }

  public AuditRequestMetadata(RequestInteractionType interactionType, JobResult job,
      ActionSource actionSource) {
    this.interactionType = interactionType;
    this.job = job;
    this.actionSource = actionSource;
  }

  /**
   * The type of interaction that triggered the change.
   */
  public RequestInteractionType getInteractionType() {
    return interactionType;
  }

  public void setInteractionType(RequestInteractionType interactionType) {
    this.interactionType = interactionType;
  }

  /**
   * The optional job in which this change happened.
   */
  public JobResult getJob() {
    return job;
  }

  public void setJob(JobResult job) {
    this.job = job;
  }

  /**
   * The source of the change.
   */
  public ActionSource getActionSource() {
    return actionSource;
  }

  public void setActionSource(ActionSource actionSource) {
    this.actionSource = actionSource;
  }

  @Override
  public String toString() {
    return "AuditRequestMetadata{interactionType='" + interactionType + "', job='" + job + "', actionSource='" + actionSource + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AuditRequestMetadata that = (AuditRequestMetadata) o;
    return Objects.equals(interactionType, that.interactionType) &&
        Objects.equals(job, that.job) &&
        Objects.equals(actionSource, that.actionSource);
  }

  @Override
  public int hashCode() {
    return Objects.hash(interactionType, job, actionSource);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The type of interaction that triggered the change.
     */
    private RequestInteractionType interactionType;

    /**
     * The optional job in which this change happened.
     */
    private JobResult job;

    /**
     * The source of the change.
     */
    private ActionSource actionSource;

    public AuditRequestMetadata build() {
      AuditRequestMetadata result = new AuditRequestMetadata();
      result.interactionType = this.interactionType;
      result.job = this.job;
      result.actionSource = this.actionSource;
      return result;
    }

    /**
     * The type of interaction that triggered the change.
     */
    public Builder interactionType(RequestInteractionType interactionType) {
      this.interactionType = interactionType;
      return this;
    }

    /**
     * The optional job in which this change happened.
     */
    public Builder job(JobResult job) {
      this.job = job;
      return this;
    }

    /**
     * The source of the change.
     */
    public Builder actionSource(ActionSource actionSource) {
      this.actionSource = actionSource;
      return this;
    }
  }
}
