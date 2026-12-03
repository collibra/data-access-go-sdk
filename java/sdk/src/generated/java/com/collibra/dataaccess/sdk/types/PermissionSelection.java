package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class PermissionSelection {
  private String scope;

  private List<String> actions;

  public PermissionSelection() {
  }

  public PermissionSelection(String scope, List<String> actions) {
    this.scope = scope;
    this.actions = actions;
  }

  public String getScope() {
    return scope;
  }

  public void setScope(String scope) {
    this.scope = scope;
  }

  public List<String> getActions() {
    return actions;
  }

  public void setActions(List<String> actions) {
    this.actions = actions;
  }

  @Override
  public String toString() {
    return "PermissionSelection{scope='" + scope + "', actions='" + actions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PermissionSelection that = (PermissionSelection) o;
    return Objects.equals(scope, that.scope) &&
        Objects.equals(actions, that.actions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(scope, actions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String scope;

    private List<String> actions;

    public PermissionSelection build() {
      PermissionSelection result = new PermissionSelection();
      result.scope = this.scope;
      result.actions = this.actions;
      return result;
    }

    public Builder scope(String scope) {
      this.scope = scope;
      return this;
    }

    public Builder actions(List<String> actions) {
      this.actions = actions;
      return this;
    }
  }
}
