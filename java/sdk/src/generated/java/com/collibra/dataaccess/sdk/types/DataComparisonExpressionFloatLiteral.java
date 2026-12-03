package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a float literal.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataComparisonExpressionFloatLiteral implements DataComparisonExpressionOperand {
  private double value;

  public DataComparisonExpressionFloatLiteral() {
  }

  public DataComparisonExpressionFloatLiteral(double value) {
    this.value = value;
  }

  public double getValue() {
    return value;
  }

  public void setValue(double value) {
    this.value = value;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionFloatLiteral{value='" + value + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionFloatLiteral that = (DataComparisonExpressionFloatLiteral) o;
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
    private double value;

    public DataComparisonExpressionFloatLiteral build() {
      DataComparisonExpressionFloatLiteral result = new DataComparisonExpressionFloatLiteral();
      result.value = this.value;
      return result;
    }

    public Builder value(double value) {
      this.value = value;
      return this;
    }
  }
}
