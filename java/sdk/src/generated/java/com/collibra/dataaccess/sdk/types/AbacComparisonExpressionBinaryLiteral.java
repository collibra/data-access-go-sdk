package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a literal of type boolean (i.e. `true` or `false`).
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AbacComparisonExpressionBinaryLiteral implements AbacComparisonExpressionOperand {
  private boolean value;

  public AbacComparisonExpressionBinaryLiteral() {
  }

  public AbacComparisonExpressionBinaryLiteral(boolean value) {
    this.value = value;
  }

  public boolean getValue() {
    return value;
  }

  public void setValue(boolean value) {
    this.value = value;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionBinaryLiteral{value='" + value + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionBinaryLiteral that = (AbacComparisonExpressionBinaryLiteral) o;
    return value == that.value;
  }

  @Override
  public int hashCode() {
    return Objects.hash(value);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private boolean value;

    public AbacComparisonExpressionBinaryLiteral build() {
      AbacComparisonExpressionBinaryLiteral result = new AbacComparisonExpressionBinaryLiteral();
      result.value = this.value;
      return result;
    }

    public Builder value(boolean value) {
      this.value = value;
      return this;
    }
  }
}
