package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Long;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the change to a duration field.
 */
@Generated
public class ModifiedDuration {
  /**
   * The old duration value.
   */
  private Long oldValue;

  /**
   * The new duration value.
   */
  private Long newValue;

  public ModifiedDuration() {
  }

  public ModifiedDuration(Long oldValue, Long newValue) {
    this.oldValue = oldValue;
    this.newValue = newValue;
  }

  /**
   * The old duration value.
   */
  public Long getOldValue() {
    return oldValue;
  }

  public void setOldValue(Long oldValue) {
    this.oldValue = oldValue;
  }

  /**
   * The new duration value.
   */
  public Long getNewValue() {
    return newValue;
  }

  public void setNewValue(Long newValue) {
    this.newValue = newValue;
  }

  @Override
  public String toString() {
    return "ModifiedDuration{oldValue='" + oldValue + "', newValue='" + newValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ModifiedDuration that = (ModifiedDuration) o;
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
     * The old duration value.
     */
    private Long oldValue;

    /**
     * The new duration value.
     */
    private Long newValue;

    public ModifiedDuration build() {
      ModifiedDuration result = new ModifiedDuration();
      result.oldValue = this.oldValue;
      result.newValue = this.newValue;
      return result;
    }

    /**
     * The old duration value.
     */
    public Builder oldValue(Long oldValue) {
      this.oldValue = oldValue;
      return this;
    }

    /**
     * The new duration value.
     */
    public Builder newValue(Long newValue) {
      this.newValue = newValue;
      return this;
    }
  }
}
