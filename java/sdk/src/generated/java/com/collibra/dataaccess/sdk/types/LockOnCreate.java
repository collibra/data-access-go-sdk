package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class LockOnCreate {
  private AccessControlAction action;

  private List<AccessControlLock> locks;

  public LockOnCreate() {
  }

  public LockOnCreate(AccessControlAction action, List<AccessControlLock> locks) {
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
    return "LockOnCreate{action='" + action + "', locks='" + locks + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    LockOnCreate that = (LockOnCreate) o;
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

    public LockOnCreate build() {
      LockOnCreate result = new LockOnCreate();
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
