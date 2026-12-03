package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents the change to the filter criteria of an access control.
 */
@Generated
public class ModifiedFilterCriteria {
  /**
   * The old filter criteria.
   */
  private DataComparisonExpression oldValue;

  /**
   * The new filter criteria.
   */
  private DataComparisonExpression newValue;

  public ModifiedFilterCriteria() {
  }

  public ModifiedFilterCriteria(DataComparisonExpression oldValue,
      DataComparisonExpression newValue) {
    this.oldValue = oldValue;
    this.newValue = newValue;
  }

  /**
   * The old filter criteria.
   */
  public DataComparisonExpression getOldValue() {
    return oldValue;
  }

  public void setOldValue(DataComparisonExpression oldValue) {
    this.oldValue = oldValue;
  }

  /**
   * The new filter criteria.
   */
  public DataComparisonExpression getNewValue() {
    return newValue;
  }

  public void setNewValue(DataComparisonExpression newValue) {
    this.newValue = newValue;
  }

  @Override
  public String toString() {
    return "ModifiedFilterCriteria{oldValue='" + oldValue + "', newValue='" + newValue + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ModifiedFilterCriteria that = (ModifiedFilterCriteria) o;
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
     * The old filter criteria.
     */
    private DataComparisonExpression oldValue;

    /**
     * The new filter criteria.
     */
    private DataComparisonExpression newValue;

    public ModifiedFilterCriteria build() {
      ModifiedFilterCriteria result = new ModifiedFilterCriteria();
      result.oldValue = this.oldValue;
      result.newValue = this.newValue;
      return result;
    }

    /**
     * The old filter criteria.
     */
    public Builder oldValue(DataComparisonExpression oldValue) {
      this.oldValue = oldValue;
      return this;
    }

    /**
     * The new filter criteria.
     */
    public Builder newValue(DataComparisonExpression newValue) {
      this.newValue = newValue;
      return this;
    }
  }
}
