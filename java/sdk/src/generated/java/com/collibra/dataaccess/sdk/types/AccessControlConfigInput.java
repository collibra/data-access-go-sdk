package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class AccessControlConfigInput {
  private List<AccessControlAction> allowedActions;

  private List<LockOnCreateInput> locksOnCreate;

  public AccessControlConfigInput() {
  }

  public AccessControlConfigInput(List<AccessControlAction> allowedActions,
      List<LockOnCreateInput> locksOnCreate) {
    this.allowedActions = allowedActions;
    this.locksOnCreate = locksOnCreate;
  }

  public List<AccessControlAction> getAllowedActions() {
    return allowedActions;
  }

  public void setAllowedActions(List<AccessControlAction> allowedActions) {
    this.allowedActions = allowedActions;
  }

  public List<LockOnCreateInput> getLocksOnCreate() {
    return locksOnCreate;
  }

  public void setLocksOnCreate(List<LockOnCreateInput> locksOnCreate) {
    this.locksOnCreate = locksOnCreate;
  }

  @Override
  public String toString() {
    return "AccessControlConfigInput{allowedActions='" + allowedActions + "', locksOnCreate='" + locksOnCreate + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlConfigInput that = (AccessControlConfigInput) o;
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

    private List<LockOnCreateInput> locksOnCreate;

    public AccessControlConfigInput build() {
      AccessControlConfigInput result = new AccessControlConfigInput();
      result.allowedActions = this.allowedActions;
      result.locksOnCreate = this.locksOnCreate;
      return result;
    }

    public Builder allowedActions(List<AccessControlAction> allowedActions) {
      this.allowedActions = allowedActions;
      return this;
    }

    public Builder locksOnCreate(List<LockOnCreateInput> locksOnCreate) {
      this.locksOnCreate = locksOnCreate;
      return this;
    }
  }
}
