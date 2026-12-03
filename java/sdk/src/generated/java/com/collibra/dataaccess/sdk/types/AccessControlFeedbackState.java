package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlFeedbackState {
  private AccessControlWhoFeedbackState who;

  public AccessControlFeedbackState() {
  }

  public AccessControlFeedbackState(AccessControlWhoFeedbackState who) {
    this.who = who;
  }

  public AccessControlWhoFeedbackState getWho() {
    return who;
  }

  public void setWho(AccessControlWhoFeedbackState who) {
    this.who = who;
  }

  @Override
  public String toString() {
    return "AccessControlFeedbackState{who='" + who + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFeedbackState that = (AccessControlFeedbackState) o;
    return Objects.equals(who, that.who);
  }

  @Override
  public int hashCode() {
    return Objects.hash(who);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControlWhoFeedbackState who;

    public AccessControlFeedbackState build() {
      AccessControlFeedbackState result = new AccessControlFeedbackState();
      result.who = this.who;
      return result;
    }

    public Builder who(AccessControlWhoFeedbackState who) {
      this.who = who;
      return this;
    }
  }
}
