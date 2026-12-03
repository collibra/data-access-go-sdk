package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to create a comparison expression (i.e. `field < value`).
 */
@Generated
public class AbacComparisonExpressionComparisonInput {
  /**
   * The operator for the expression.
   */
  private AbacComparisonExpressionComparisonOperator operator;

  /**
   * The field to compare the value against.
   */
  private String leftOperand;

  /**
   * The value operand.
   */
  private AbacComparisonExpressionOperandInput rightOperand;

  public AbacComparisonExpressionComparisonInput() {
  }

  public AbacComparisonExpressionComparisonInput(
      AbacComparisonExpressionComparisonOperator operator, String leftOperand,
      AbacComparisonExpressionOperandInput rightOperand) {
    this.operator = operator;
    this.leftOperand = leftOperand;
    this.rightOperand = rightOperand;
  }

  /**
   * The operator for the expression.
   */
  public AbacComparisonExpressionComparisonOperator getOperator() {
    return operator;
  }

  public void setOperator(AbacComparisonExpressionComparisonOperator operator) {
    this.operator = operator;
  }

  /**
   * The field to compare the value against.
   */
  public String getLeftOperand() {
    return leftOperand;
  }

  public void setLeftOperand(String leftOperand) {
    this.leftOperand = leftOperand;
  }

  /**
   * The value operand.
   */
  public AbacComparisonExpressionOperandInput getRightOperand() {
    return rightOperand;
  }

  public void setRightOperand(AbacComparisonExpressionOperandInput rightOperand) {
    this.rightOperand = rightOperand;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionComparisonInput{operator='" + operator + "', leftOperand='" + leftOperand + "', rightOperand='" + rightOperand + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionComparisonInput that = (AbacComparisonExpressionComparisonInput) o;
    return Objects.equals(operator, that.operator) &&
        Objects.equals(leftOperand, that.leftOperand) &&
        Objects.equals(rightOperand, that.rightOperand);
  }

  @Override
  public int hashCode() {
    return Objects.hash(operator, leftOperand, rightOperand);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The operator for the expression.
     */
    private AbacComparisonExpressionComparisonOperator operator;

    /**
     * The field to compare the value against.
     */
    private String leftOperand;

    /**
     * The value operand.
     */
    private AbacComparisonExpressionOperandInput rightOperand;

    public AbacComparisonExpressionComparisonInput build() {
      AbacComparisonExpressionComparisonInput result = new AbacComparisonExpressionComparisonInput();
      result.operator = this.operator;
      result.leftOperand = this.leftOperand;
      result.rightOperand = this.rightOperand;
      return result;
    }

    /**
     * The operator for the expression.
     */
    public Builder operator(AbacComparisonExpressionComparisonOperator operator) {
      this.operator = operator;
      return this;
    }

    /**
     * The field to compare the value against.
     */
    public Builder leftOperand(String leftOperand) {
      this.leftOperand = leftOperand;
      return this;
    }

    /**
     * The value operand.
     */
    public Builder rightOperand(AbacComparisonExpressionOperandInput rightOperand) {
      this.rightOperand = rightOperand;
      return this;
    }
  }
}
