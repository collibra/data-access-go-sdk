package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents the change to a time field.
 */
@Generated
public class ModifiedTime {
  /**
   * The old time value.
   */
  private Instant oldValue;

  /**
   * The new time value.
   */
  private Instant newValue;

  public ModifiedTime() {
  }

  public ModifiedTime(Instant oldValue, Instant newValue) {
    this.oldValue = oldValue;
    this.newValue = newValue;
  }

  /**
   * The old time value.
   */
  public Instant getOldValue() {
    return oldValue;
  }

  public void setOldValue(Instant oldValue) {
    this.oldValue = oldValue;
  }

  /**
   * The new time value.
   */
  public Instant getNewValue() {
    return newValue;
  }

  public void setNewValue(Instant newValue) {
    this.newValue = newValue;
  }

  @Override
  public String toString() {
    return "ModifiedTime{oldValue='" + oldValue + "', newValue='" + newValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ModifiedTime that = (ModifiedTime) o;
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
     * The old time value.
     */
    private Instant oldValue;

    /**
     * The new time value.
     */
    private Instant newValue;

    public ModifiedTime build() {
      ModifiedTime result = new ModifiedTime();
      result.oldValue = this.oldValue;
      result.newValue = this.newValue;
      return result;
    }

    /**
     * The old time value.
     */
    public Builder oldValue(Instant oldValue) {
      this.oldValue = oldValue;
      return this;
    }

    /**
     * The new time value.
     */
    public Builder newValue(Instant newValue) {
      this.newValue = newValue;
      return this;
    }
  }
}
