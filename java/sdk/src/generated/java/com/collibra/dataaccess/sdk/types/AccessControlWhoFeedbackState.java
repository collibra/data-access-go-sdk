package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class AccessControlWhoFeedbackState {
  private List<String> users;

  private List<String> inheritFrom;

  private List<String> recipients;

  public AccessControlWhoFeedbackState() {
  }

  public AccessControlWhoFeedbackState(List<String> users, List<String> inheritFrom,
      List<String> recipients) {
    this.users = users;
    this.inheritFrom = inheritFrom;
    this.recipients = recipients;
  }

  public List<String> getUsers() {
    return users;
  }

  public void setUsers(List<String> users) {
    this.users = users;
  }

  public List<String> getInheritFrom() {
    return inheritFrom;
  }

  public void setInheritFrom(List<String> inheritFrom) {
    this.inheritFrom = inheritFrom;
  }

  public List<String> getRecipients() {
    return recipients;
  }

  public void setRecipients(List<String> recipients) {
    this.recipients = recipients;
  }

  @Override
  public String toString() {
    return "AccessControlWhoFeedbackState{users='" + users + "', inheritFrom='" + inheritFrom + "', recipients='" + recipients + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhoFeedbackState that = (AccessControlWhoFeedbackState) o;
    return Objects.equals(users, that.users) &&
        Objects.equals(inheritFrom, that.inheritFrom) &&
        Objects.equals(recipients, that.recipients);
  }

  @Override
  public int hashCode() {
    return Objects.hash(users, inheritFrom, recipients);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> users;

    private List<String> inheritFrom;

    private List<String> recipients;

    public AccessControlWhoFeedbackState build() {
      AccessControlWhoFeedbackState result = new AccessControlWhoFeedbackState();
      result.users = this.users;
      result.inheritFrom = this.inheritFrom;
      result.recipients = this.recipients;
      return result;
    }

    public Builder users(List<String> users) {
      this.users = users;
      return this;
    }

    public Builder inheritFrom(List<String> inheritFrom) {
      this.inheritFrom = inheritFrom;
      return this;
    }

    public Builder recipients(List<String> recipients) {
      this.recipients = recipients;
      return this;
    }
  }
}
