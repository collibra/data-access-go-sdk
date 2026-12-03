package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ApplicationPermission {
  private String scope;

  private String action;

  public ApplicationPermission() {
  }

  public ApplicationPermission(String scope, String action) {
    this.scope = scope;
    this.action = action;
  }

  public String getScope() {
    return scope;
  }

  public void setScope(String scope) {
    this.scope = scope;
  }

  public String getAction() {
    return action;
  }

  public void setAction(String action) {
    this.action = action;
  }

  @Override
  public String toString() {
    return "ApplicationPermission{scope='" + scope + "', action='" + action + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ApplicationPermission that = (ApplicationPermission) o;
    return Objects.equals(scope, that.scope) &&
        Objects.equals(action, that.action);
  }

  @Override
  public int hashCode() {
    return Objects.hash(scope, action);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String scope;

    private String action;

    public ApplicationPermission build() {
      ApplicationPermission result = new ApplicationPermission();
      result.scope = this.scope;
      result.action = this.action;
      return result;
    }

    public Builder scope(String scope) {
      this.scope = scope;
      return this;
    }

    public Builder action(String action) {
      this.action = action;
      return this;
    }
  }
}
