package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a unary expression (e.g. `NOT X`).
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataComparisonExpressionUnaryExpression implements DataComparisonExpression {
  /**
   * The unary operator to use.
   */
  private BinaryExpressionUnaryExpressionOperator operator;

  /**
   * The operand for the expression.
   */
  private DataComparisonExpression operand;

  public DataComparisonExpressionUnaryExpression() {
  }

  public DataComparisonExpressionUnaryExpression(BinaryExpressionUnaryExpressionOperator operator,
      DataComparisonExpression operand) {
    this.operator = operator;
    this.operand = operand;
  }

  /**
   * The unary operator to use.
   */
  public BinaryExpressionUnaryExpressionOperator getOperator() {
    return operator;
  }

  public void setOperator(BinaryExpressionUnaryExpressionOperator operator) {
    this.operator = operator;
  }

  /**
   * The operand for the expression.
   */
  public DataComparisonExpression getOperand() {
    return operand;
  }

  public void setOperand(DataComparisonExpression operand) {
    this.operand = operand;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionUnaryExpression{operator='" + operator + "', operand='" + operand + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionUnaryExpression that = (DataComparisonExpressionUnaryExpression) o;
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
     * The unary operator to use.
     */
    private BinaryExpressionUnaryExpressionOperator operator;

    /**
     * The operand for the expression.
     */
    private DataComparisonExpression operand;

    public DataComparisonExpressionUnaryExpression build() {
      DataComparisonExpressionUnaryExpression result = new DataComparisonExpressionUnaryExpression();
      result.operator = this.operator;
      result.operand = this.operand;
      return result;
    }

    /**
     * The unary operator to use.
     */
    public Builder operator(BinaryExpressionUnaryExpressionOperator operator) {
      this.operator = operator;
      return this;
    }

    /**
     * The operand for the expression.
     */
    public Builder operand(DataComparisonExpression operand) {
      this.operand = operand;
      return this;
    }
  }
}
