package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents an integer literal.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataComparisonExpressionIntLiteral implements DataComparisonExpressionOperand {
  private int value;

  public DataComparisonExpressionIntLiteral() {
  }

  public DataComparisonExpressionIntLiteral(int value) {
    this.value = value;
  }

  public int getValue() {
    return value;
  }

  public void setValue(int value) {
    this.value = value;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionIntLiteral{value='" + value + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionIntLiteral that = (DataComparisonExpressionIntLiteral) o;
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
    private int value;

    public DataComparisonExpressionIntLiteral build() {
      DataComparisonExpressionIntLiteral result = new DataComparisonExpressionIntLiteral();
      result.value = this.value;
      return result;
    }

    public Builder value(int value) {
      this.value = value;
      return this;
    }
  }
}
