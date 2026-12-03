package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class WhoItemImport {
  private List<String> users;

  private List<String> accessControls;

  private List<String> recipients;

  public WhoItemImport() {
  }

  public WhoItemImport(List<String> users, List<String> accessControls, List<String> recipients) {
    this.users = users;
    this.accessControls = accessControls;
    this.recipients = recipients;
  }

  public List<String> getUsers() {
    return users;
  }

  public void setUsers(List<String> users) {
    this.users = users;
  }

  public List<String> getAccessControls() {
    return accessControls;
  }

  public void setAccessControls(List<String> accessControls) {
    this.accessControls = accessControls;
  }

  public List<String> getRecipients() {
    return recipients;
  }

  public void setRecipients(List<String> recipients) {
    this.recipients = recipients;
  }

  @Override
  public String toString() {
    return "WhoItemImport{users='" + users + "', accessControls='" + accessControls + "', recipients='" + recipients + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    WhoItemImport that = (WhoItemImport) o;
    return Objects.equals(users, that.users) &&
        Objects.equals(accessControls, that.accessControls) &&
        Objects.equals(recipients, that.recipients);
  }

  @Override
  public int hashCode() {
    return Objects.hash(users, accessControls, recipients);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<String> users;

    private List<String> accessControls;

    private List<String> recipients;

    public WhoItemImport build() {
      WhoItemImport result = new WhoItemImport();
      result.users = this.users;
      result.accessControls = this.accessControls;
      result.recipients = this.recipients;
      return result;
    }

    public Builder users(List<String> users) {
      this.users = users;
      return this;
    }

    public Builder accessControls(List<String> accessControls) {
      this.accessControls = accessControls;
      return this;
    }

    public Builder recipients(List<String> recipients) {
      this.recipients = recipients;
      return this;
    }
  }
}
