package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to create a unary expression (e.g. `NOT X`).
 */
@Generated
public class DataComparisonExpressionUnaryExpressionInput {
  /**
   * The operator to use.
   */
  private BinaryExpressionUnaryExpressionOperator operator;

  /**
   * The operand to use with the operator.
   */
  private DataComparisonExpressionInput operand;

  public DataComparisonExpressionUnaryExpressionInput() {
  }

  public DataComparisonExpressionUnaryExpressionInput(
      BinaryExpressionUnaryExpressionOperator operator, DataComparisonExpressionInput operand) {
    this.operator = operator;
    this.operand = operand;
  }

  /**
   * The operator to use.
   */
  public BinaryExpressionUnaryExpressionOperator getOperator() {
    return operator;
  }

  public void setOperator(BinaryExpressionUnaryExpressionOperator operator) {
    this.operator = operator;
  }

  /**
   * The operand to use with the operator.
   */
  public DataComparisonExpressionInput getOperand() {
    return operand;
  }

  public void setOperand(DataComparisonExpressionInput operand) {
    this.operand = operand;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionUnaryExpressionInput{operator='" + operator + "', operand='" + operand + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionUnaryExpressionInput that = (DataComparisonExpressionUnaryExpressionInput) o;
    return Objects.equals(operator, that.operator) &&
        Objects.equals(operand, that.operand);
  }

  @Override
  public int hashCode() {
    return Objects.hash(operator, operand);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The operator to use.
     */
    private BinaryExpressionUnaryExpressionOperator operator;

    /**
     * The operand to use with the operator.
     */
    private DataComparisonExpressionInput operand;

    public DataComparisonExpressionUnaryExpressionInput build() {
      DataComparisonExpressionUnaryExpressionInput result = new DataComparisonExpressionUnaryExpressionInput();
      result.operator = this.operator;
      result.operand = this.operand;
      return result;
    }

    /**
     * The operator to use.
     */
    public Builder operator(BinaryExpressionUnaryExpressionOperator operator) {
      this.operator = operator;
      return this;
    }

    /**
     * The operand to use with the operator.
     */
    public Builder operand(DataComparisonExpressionInput operand) {
      this.operand = operand;
      return this;
    }
  }
}
