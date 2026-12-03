package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the change to the state of an access control.
 */
@Generated
public class ModifiedAccessControlState {
  /**
   * The old state.
   */
  private AccessControlState oldValue;

  /**
   * The new state.
   */
  private AccessControlState newValue;

  public ModifiedAccessControlState() {
  }

  public ModifiedAccessControlState(AccessControlState oldValue, AccessControlState newValue) {
    this.oldValue = oldValue;
    this.newValue = newValue;
  }

  /**
   * The old state.
   */
  public AccessControlState getOldValue() {
    return oldValue;
  }

  public void setOldValue(AccessControlState oldValue) {
    this.oldValue = oldValue;
  }

  /**
   * The new state.
   */
  public AccessControlState getNewValue() {
    return newValue;
  }

  public void setNewValue(AccessControlState newValue) {
    this.newValue = newValue;
  }

  @Override
  public String toString() {
    return "ModifiedAccessControlState{oldValue='" + oldValue + "', newValue='" + newValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ModifiedAccessControlState that = (ModifiedAccessControlState) o;
    return Objects.equals(oldValue, that.oldValue) &&
        Objects.equals(newValue, that.newValue);
  }

  @Override
  public int hashCode() {
    return Objects.hash(oldValue, newValue);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The old state.
     */
    private AccessControlState oldValue;

    /**
     * The new state.
     */
    private AccessControlState newValue;

    public ModifiedAccessControlState build() {
      ModifiedAccessControlState result = new ModifiedAccessControlState();
      result.oldValue = this.oldValue;
      result.newValue = this.newValue;
      return result;
    }

    /**
     * The old state.
     */
    public Builder oldValue(AccessControlState oldValue) {
      this.oldValue = oldValue;
      return this;
    }

    /**
     * The new state.
     */
    public Builder newValue(AccessControlState newValue) {
      this.newValue = newValue;
      return this;
    }
  }
}
