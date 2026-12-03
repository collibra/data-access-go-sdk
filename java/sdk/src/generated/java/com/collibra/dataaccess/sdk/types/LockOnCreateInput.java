package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class LockOnCreateInput {
  private AccessControlAction action;

  private List<AccessControlLock> locks;

  public LockOnCreateInput() {
  }

  public LockOnCreateInput(AccessControlAction action, List<AccessControlLock> locks) {
    this.action = action;
    this.locks = locks;
  }

  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  public List<AccessControlLock> getLocks() {
    return locks;
  }

  public void setLocks(List<AccessControlLock> locks) {
    this.locks = locks;
  }

  @Override
  public String toString() {
    return "LockOnCreateInput{action='" + action + "', locks='" + locks + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    LockOnCreateInput that = (LockOnCreateInput) o;
    return Objects.equals(action, that.action) &&
        Objects.equals(locks, that.locks);
  }

  @Override
  public int hashCode() {
    return Objects.hash(action, locks);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControlAction action;

    private List<AccessControlLock> locks;

    public LockOnCreateInput build() {
      LockOnCreateInput result = new LockOnCreateInput();
      result.action = this.action;
      result.locks = this.locks;
      return result;
    }

    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    public Builder locks(List<AccessControlLock> locks) {
      this.locks = locks;
      return this;
    }
  }
}
