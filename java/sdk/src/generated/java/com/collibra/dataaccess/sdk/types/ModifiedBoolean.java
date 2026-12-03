package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the change to a boolean field.
 */
@Generated
public class ModifiedBoolean {
  /**
   * The old boolean value.
   */
  private Boolean oldValue;

  /**
   * The new boolean value.
   */
  private Boolean newValue;

  public ModifiedBoolean() {
  }

  public ModifiedBoolean(Boolean oldValue, Boolean newValue) {
    this.oldValue = oldValue;
    this.newValue = newValue;
  }

  /**
   * The old boolean value.
   */
  public Boolean getOldValue() {
    return oldValue;
  }

  public void setOldValue(Boolean oldValue) {
    this.oldValue = oldValue;
  }

  /**
   * The new boolean value.
   */
  public Boolean getNewValue() {
    return newValue;
  }

  public void setNewValue(Boolean newValue) {
    this.newValue = newValue;
  }

  @Override
  public String toString() {
    return "ModifiedBoolean{oldValue='" + oldValue + "', newValue='" + newValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ModifiedBoolean that = (ModifiedBoolean) o;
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
     * The old boolean value.
     */
    private Boolean oldValue;

    /**
     * The new boolean value.
     */
    private Boolean newValue;

    public ModifiedBoolean build() {
      ModifiedBoolean result = new ModifiedBoolean();
      result.oldValue = this.oldValue;
      result.newValue = this.newValue;
      return result;
    }

    /**
     * The old boolean value.
     */
    public Builder oldValue(Boolean oldValue) {
      this.oldValue = oldValue;
      return this;
    }

    /**
     * The new boolean value.
     */
    public Builder newValue(Boolean newValue) {
      this.newValue = newValue;
      return this;
    }
  }
}
