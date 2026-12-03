package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class AccessControlConfig {
  private List<AccessControlAction> allowedActions;

  private List<LockOnCreate> locksOnCreate;

  public AccessControlConfig() {
  }

  public AccessControlConfig(List<AccessControlAction> allowedActions,
      List<LockOnCreate> locksOnCreate) {
    this.allowedActions = allowedActions;
    this.locksOnCreate = locksOnCreate;
  }

  public List<AccessControlAction> getAllowedActions() {
    return allowedActions;
  }

  public void setAllowedActions(List<AccessControlAction> allowedActions) {
    this.allowedActions = allowedActions;
  }

  public List<LockOnCreate> getLocksOnCreate() {
    return locksOnCreate;
  }

  public void setLocksOnCreate(List<LockOnCreate> locksOnCreate) {
    this.locksOnCreate = locksOnCreate;
  }

  @Override
  public String toString() {
    return "AccessControlConfig{allowedActions='" + allowedActions + "', locksOnCreate='" + locksOnCreate + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlConfig that = (AccessControlConfig) o;
    return Objects.equals(allowedActions, that.allowedActions) &&
        Objects.equals(locksOnCreate, that.locksOnCreate);
  }

  @Override
  public int hashCode() {
    return Objects.hash(allowedActions, locksOnCreate);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<AccessControlAction> allowedActions;

    private List<LockOnCreate> locksOnCreate;

    public AccessControlConfig build() {
      AccessControlConfig result = new AccessControlConfig();
      result.allowedActions = this.allowedActions;
      result.locksOnCreate = this.locksOnCreate;
      return result;
    }

    public Builder allowedActions(List<AccessControlAction> allowedActions) {
      this.allowedActions = allowedActions;
      return this;
    }

    public Builder locksOnCreate(List<LockOnCreate> locksOnCreate) {
      this.locksOnCreate = locksOnCreate;
      return this;
    }
  }
}
