package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the change to a string field.
 */
@Generated
public class ModifiedString {
  /**
   * The old string value.
   */
  private String oldValue;

  /**
   * The new string value.
   */
  private String newValue;

  public ModifiedString() {
  }

  public ModifiedString(String oldValue, String newValue) {
    this.oldValue = oldValue;
    this.newValue = newValue;
  }

  /**
   * The old string value.
   */
  public String getOldValue() {
    return oldValue;
  }

  public void setOldValue(String oldValue) {
    this.oldValue = oldValue;
  }

  /**
   * The new string value.
   */
  public String getNewValue() {
    return newValue;
  }

  public void setNewValue(String newValue) {
    this.newValue = newValue;
  }

  @Override
  public String toString() {
    return "ModifiedString{oldValue='" + oldValue + "', newValue='" + newValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ModifiedString that = (ModifiedString) o;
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
     * The old string value.
     */
    private String oldValue;

    /**
     * The new string value.
     */
    private String newValue;

    public ModifiedString build() {
      ModifiedString result = new ModifiedString();
      result.oldValue = this.oldValue;
      result.newValue = this.newValue;
      return result;
    }

    /**
     * The old string value.
     */
    public Builder oldValue(String oldValue) {
      this.oldValue = oldValue;
      return this;
    }

    /**
     * The new string value.
     */
    public Builder newValue(String newValue) {
      this.newValue = newValue;
      return this;
    }
  }
}
