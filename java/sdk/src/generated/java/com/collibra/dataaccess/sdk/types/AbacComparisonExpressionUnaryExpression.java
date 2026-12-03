package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a unary expression (e.g. `NOT X`)?
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AbacComparisonExpressionUnaryExpression implements AbacComparisonExpression {
  /**
   * The unary operator to use.
   */
  private BinaryExpressionUnaryExpressionOperator operator;

  /**
   * The operand for the expression.
   */
  private AbacComparisonExpression operand;

  public AbacComparisonExpressionUnaryExpression() {
  }

  public AbacComparisonExpressionUnaryExpression(BinaryExpressionUnaryExpressionOperator operator,
      AbacComparisonExpression operand) {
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
  public AbacComparisonExpression getOperand() {
    return operand;
  }

  public void setOperand(AbacComparisonExpression operand) {
    this.operand = operand;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionUnaryExpression{operator='" + operator + "', operand='" + operand + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionUnaryExpression that = (AbacComparisonExpressionUnaryExpression) o;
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
    private AbacComparisonExpression operand;

    public AbacComparisonExpressionUnaryExpression build() {
      AbacComparisonExpressionUnaryExpression result = new AbacComparisonExpressionUnaryExpression();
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
    public Builder operand(AbacComparisonExpression operand) {
      this.operand = operand;
      return this;
    }
  }
}
