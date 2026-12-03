package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AttestationDecisionInput {
  private String whoEntryId;

  private WhoEntityType whoEntryType;

  private AttestationDecisionType decision;

  public AttestationDecisionInput() {
  }

  public AttestationDecisionInput(String whoEntryId, WhoEntityType whoEntryType,
      AttestationDecisionType decision) {
    this.whoEntryId = whoEntryId;
    this.whoEntryType = whoEntryType;
    this.decision = decision;
  }

  public String getWhoEntryId() {
    return whoEntryId;
  }

  public void setWhoEntryId(String whoEntryId) {
    this.whoEntryId = whoEntryId;
  }

  public WhoEntityType getWhoEntryType() {
    return whoEntryType;
  }

  public void setWhoEntryType(WhoEntityType whoEntryType) {
    this.whoEntryType = whoEntryType;
  }

  public AttestationDecisionType getDecision() {
    return decision;
  }

  public void setDecision(AttestationDecisionType decision) {
    this.decision = decision;
  }

  @Override
  public String toString() {
    return "AttestationDecisionInput{whoEntryId='" + whoEntryId + "', whoEntryType='" + whoEntryType + "', decision='" + decision + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AttestationDecisionInput that = (AttestationDecisionInput) o;
    return Objects.equals(whoEntryId, that.whoEntryId) &&
        Objects.equals(whoEntryType, that.whoEntryType) &&
        Objects.equals(decision, that.decision);
  }

  @Override
  public int hashCode() {
    return Objects.hash(whoEntryId, whoEntryType, decision);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String whoEntryId;

    private WhoEntityType whoEntryType;

    private AttestationDecisionType decision;

    public AttestationDecisionInput build() {
      AttestationDecisionInput result = new AttestationDecisionInput();
      result.whoEntryId = this.whoEntryId;
      result.whoEntryType = this.whoEntryType;
      result.decision = this.decision;
      return result;
    }

    public Builder whoEntryId(String whoEntryId) {
      this.whoEntryId = whoEntryId;
      return this;
    }

    public Builder whoEntryType(WhoEntityType whoEntryType) {
      this.whoEntryType = whoEntryType;
      return this;
    }

    public Builder decision(AttestationDecisionType decision) {
      this.decision = decision;
      return this;
    }
  }
}
