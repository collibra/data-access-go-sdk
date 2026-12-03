package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class DataObjectAccessibilityFilter {
  private boolean excludeAssumable = false;

  private boolean excludeNonAssumable = false;

  public DataObjectAccessibilityFilter() {
  }

  public DataObjectAccessibilityFilter(boolean excludeAssumable, boolean excludeNonAssumable) {
    this.excludeAssumable = excludeAssumable;
    this.excludeNonAssumable = excludeNonAssumable;
  }

  public boolean getExcludeAssumable() {
    return excludeAssumable;
  }

  public void setExcludeAssumable(boolean excludeAssumable) {
    this.excludeAssumable = excludeAssumable;
  }

  public boolean getExcludeNonAssumable() {
    return excludeNonAssumable;
  }

  public void setExcludeNonAssumable(boolean excludeNonAssumable) {
    this.excludeNonAssumable = excludeNonAssumable;
  }

  @Override
  public String toString() {
    return "DataObjectAccessibilityFilter{excludeAssumable='" + excludeAssumable + "', excludeNonAssumable='" + excludeNonAssumable + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectAccessibilityFilter that = (DataObjectAccessibilityFilter) o;
    return excludeAssumable == that.excludeAssumable &&
        excludeNonAssumable == that.excludeNonAssumable;
  }

  @Override
  public int hashCode() {
    return Objects.hash(excludeAssumable, excludeNonAssumable);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private boolean excludeAssumable = false;

    private boolean excludeNonAssumable = false;

    public DataObjectAccessibilityFilter build() {
      DataObjectAccessibilityFilter result = new DataObjectAccessibilityFilter();
      result.excludeAssumable = this.excludeAssumable;
      result.excludeNonAssumable = this.excludeNonAssumable;
      return result;
    }

    public Builder excludeAssumable(boolean excludeAssumable) {
      this.excludeAssumable = excludeAssumable;
      return this;
    }

    public Builder excludeNonAssumable(boolean excludeNonAssumable) {
      this.excludeNonAssumable = excludeNonAssumable;
      return this;
    }
  }
}
