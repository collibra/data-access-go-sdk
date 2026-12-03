package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AttestationDecision {
  private String id;

  private AccessWhoItemItem whoItem;

  private AttestationDecisionType decision;

  public AttestationDecision() {
  }

  public AttestationDecision(String id, AccessWhoItemItem whoItem,
      AttestationDecisionType decision) {
    this.id = id;
    this.whoItem = whoItem;
    this.decision = decision;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public AccessWhoItemItem getWhoItem() {
    return whoItem;
  }

  public void setWhoItem(AccessWhoItemItem whoItem) {
    this.whoItem = whoItem;
  }

  public AttestationDecisionType getDecision() {
    return decision;
  }

  public void setDecision(AttestationDecisionType decision) {
    this.decision = decision;
  }

  @Override
  public String toString() {
    return "AttestationDecision{id='" + id + "', whoItem='" + whoItem + "', decision='" + decision + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AttestationDecision that = (AttestationDecision) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(whoItem, that.whoItem) &&
        Objects.equals(decision, that.decision);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, whoItem, decision);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private AccessWhoItemItem whoItem;

    private AttestationDecisionType decision;

    public AttestationDecision build() {
      AttestationDecision result = new AttestationDecision();
      result.id = this.id;
      result.whoItem = this.whoItem;
      result.decision = this.decision;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder whoItem(AccessWhoItemItem whoItem) {
      this.whoItem = whoItem;
      return this;
    }

    public Builder decision(AttestationDecisionType decision) {
      this.decision = decision;
      return this;
    }
  }
}
