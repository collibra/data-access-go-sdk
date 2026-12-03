package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlMatchSideEffect {
  private AccessControlMatchSideEffectWhoItem who;

  private DataObject what;

  private String permission;

  public AccessControlMatchSideEffect() {
  }

  public AccessControlMatchSideEffect(AccessControlMatchSideEffectWhoItem who, DataObject what,
      String permission) {
    this.who = who;
    this.what = what;
    this.permission = permission;
  }

  public AccessControlMatchSideEffectWhoItem getWho() {
    return who;
  }

  public void setWho(AccessControlMatchSideEffectWhoItem who) {
    this.who = who;
  }

  public DataObject getWhat() {
    return what;
  }

  public void setWhat(DataObject what) {
    this.what = what;
  }

  public String getPermission() {
    return permission;
  }

  public void setPermission(String permission) {
    this.permission = permission;
  }

  @Override
  public String toString() {
    return "AccessControlMatchSideEffect{who='" + who + "', what='" + what + "', permission='" + permission + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlMatchSideEffect that = (AccessControlMatchSideEffect) o;
    return Objects.equals(who, that.who) &&
        Objects.equals(what, that.what) &&
        Objects.equals(permission, that.permission);
  }

  @Override
  public int hashCode() {
    return Objects.hash(who, what, permission);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControlMatchSideEffectWhoItem who;

    private DataObject what;

    private String permission;

    public AccessControlMatchSideEffect build() {
      AccessControlMatchSideEffect result = new AccessControlMatchSideEffect();
      result.who = this.who;
      result.what = this.what;
      result.permission = this.permission;
      return result;
    }

    public Builder who(AccessControlMatchSideEffectWhoItem who) {
      this.who = who;
      return this;
    }

    public Builder what(DataObject what) {
      this.what = what;
      return this;
    }

    public Builder permission(String permission) {
      this.permission = permission;
      return this;
    }
  }
}
