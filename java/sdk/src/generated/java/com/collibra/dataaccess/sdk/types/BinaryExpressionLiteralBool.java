package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a simple boolean expression stating either `true` or `false`'.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class BinaryExpressionLiteralBool implements AbacComparisonExpression, DataComparisonExpression {
  private boolean value;

  public BinaryExpressionLiteralBool() {
  }

  public BinaryExpressionLiteralBool(boolean value) {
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
    return "BinaryExpressionLiteralBool{value='" + value + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    BinaryExpressionLiteralBool that = (BinaryExpressionLiteralBool) o;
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

    public BinaryExpressionLiteralBool build() {
      BinaryExpressionLiteralBool result = new BinaryExpressionLiteralBool();
      result.value = this.value;
      return result;
    }

    public Builder value(boolean value) {
      this.value = value;
      return this;
    }
  }
}
