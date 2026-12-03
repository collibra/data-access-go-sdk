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
public class DataComparisonExpressionComparisonInput {
  /**
   * The operator for the expression.
   */
  private DataComparisonExpressionComparisonOperator operator;

  /**
   * The left operand.
   */
  private DataComparisonExpressionOperandInput leftOperand;

  /**
   * The right operand.
   */
  private DataComparisonExpressionOperandInput rightOperand;

  public DataComparisonExpressionComparisonInput() {
  }

  public DataComparisonExpressionComparisonInput(
      DataComparisonExpressionComparisonOperator operator,
      DataComparisonExpressionOperandInput leftOperand,
      DataComparisonExpressionOperandInput rightOperand) {
    this.operator = operator;
    this.leftOperand = leftOperand;
    this.rightOperand = rightOperand;
  }

  /**
   * The operator for the expression.
   */
  public DataComparisonExpressionComparisonOperator getOperator() {
    return operator;
  }

  public void setOperator(DataComparisonExpressionComparisonOperator operator) {
    this.operator = operator;
  }

  /**
   * The left operand.
   */
  public DataComparisonExpressionOperandInput getLeftOperand() {
    return leftOperand;
  }

  public void setLeftOperand(DataComparisonExpressionOperandInput leftOperand) {
    this.leftOperand = leftOperand;
  }

  /**
   * The right operand.
   */
  public DataComparisonExpressionOperandInput getRightOperand() {
    return rightOperand;
  }

  public void setRightOperand(DataComparisonExpressionOperandInput rightOperand) {
    this.rightOperand = rightOperand;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionComparisonInput{operator='" + operator + "', leftOperand='" + leftOperand + "', rightOperand='" + rightOperand + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionComparisonInput that = (DataComparisonExpressionComparisonInput) o;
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
    private DataComparisonExpressionComparisonOperator operator;

    /**
     * The left operand.
     */
    private DataComparisonExpressionOperandInput leftOperand;

    /**
     * The right operand.
     */
    private DataComparisonExpressionOperandInput rightOperand;

    public DataComparisonExpressionComparisonInput build() {
      DataComparisonExpressionComparisonInput result = new DataComparisonExpressionComparisonInput();
      result.operator = this.operator;
      result.leftOperand = this.leftOperand;
      result.rightOperand = this.rightOperand;
      return result;
    }

    /**
     * The operator for the expression.
     */
    public Builder operator(DataComparisonExpressionComparisonOperator operator) {
      this.operator = operator;
      return this;
    }

    /**
     * The left operand.
     */
    public Builder leftOperand(DataComparisonExpressionOperandInput leftOperand) {
      this.leftOperand = leftOperand;
      return this;
    }

    /**
     * The right operand.
     */
    public Builder rightOperand(DataComparisonExpressionOperandInput rightOperand) {
      this.rightOperand = rightOperand;
      return this;
    }
  }
}
