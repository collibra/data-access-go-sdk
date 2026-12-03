package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

@Generated
public class UserInput {
  private String name;

  private String email;

  private UserType type;

  private String delegateTo;

  private Instant delegationStart;

  private Instant delegationEnd;

  public UserInput() {
  }

  public UserInput(String name, String email, UserType type, String delegateTo,
      Instant delegationStart, Instant delegationEnd) {
    this.name = name;
    this.email = email;
    this.type = type;
    this.delegateTo = delegateTo;
    this.delegationStart = delegationStart;
    this.delegationEnd = delegationEnd;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getEmail() {
    return email;
  }

  public void setEmail(String email) {
    this.email = email;
  }

  public UserType getType() {
    return type;
  }

  public void setType(UserType type) {
    this.type = type;
  }

  public String getDelegateTo() {
    return delegateTo;
  }

  public void setDelegateTo(String delegateTo) {
    this.delegateTo = delegateTo;
  }

  public Instant getDelegationStart() {
    return delegationStart;
  }

  public void setDelegationStart(Instant delegationStart) {
    this.delegationStart = delegationStart;
  }

  public Instant getDelegationEnd() {
    return delegationEnd;
  }

  public void setDelegationEnd(Instant delegationEnd) {
    this.delegationEnd = delegationEnd;
  }

  @Override
  public String toString() {
    return "UserInput{name='" + name + "', email='" + email + "', type='" + type + "', delegateTo='" + delegateTo + "', delegationStart='" + delegationStart + "', delegationEnd='" + delegationEnd + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserInput that = (UserInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(email, that.email) &&
        Objects.equals(type, that.type) &&
        Objects.equals(delegateTo, that.delegateTo) &&
        Objects.equals(delegationStart, that.delegationStart) &&
        Objects.equals(delegationEnd, that.delegationEnd);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, email, type, delegateTo, delegationStart, delegationEnd);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String name;

    private String email;

    private UserType type;

    private String delegateTo;

    private Instant delegationStart;

    private Instant delegationEnd;

    public UserInput build() {
      UserInput result = new UserInput();
      result.name = this.name;
      result.email = this.email;
      result.type = this.type;
      result.delegateTo = this.delegateTo;
      result.delegationStart = this.delegationStart;
      result.delegationEnd = this.delegationEnd;
      return result;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder email(String email) {
      this.email = email;
      return this;
    }

    public Builder type(UserType type) {
      this.type = type;
      return this;
    }

    public Builder delegateTo(String delegateTo) {
      this.delegateTo = delegateTo;
      return this;
    }

    public Builder delegationStart(Instant delegationStart) {
      this.delegationStart = delegationStart;
      return this;
    }

    public Builder delegationEnd(Instant delegationEnd) {
      this.delegationEnd = delegationEnd;
      return this;
    }
  }
}
