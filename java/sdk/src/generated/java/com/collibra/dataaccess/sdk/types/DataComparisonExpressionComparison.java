package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a single simple comparison expression (i.e. `A < B`)
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataComparisonExpressionComparison implements DataComparisonExpression {
  /**
   * The comparison operator to use.
   */
  private DataComparisonExpressionComparisonOperator operator;

  /**
   * The left operand.
   */
  private DataComparisonExpressionOperand leftOperand;

  /**
   * The right operand.
   */
  private DataComparisonExpressionOperand rightOperand;

  public DataComparisonExpressionComparison() {
  }

  public DataComparisonExpressionComparison(DataComparisonExpressionComparisonOperator operator,
      DataComparisonExpressionOperand leftOperand, DataComparisonExpressionOperand rightOperand) {
    this.operator = operator;
    this.leftOperand = leftOperand;
    this.rightOperand = rightOperand;
  }

  /**
   * The comparison operator to use.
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
  public DataComparisonExpressionOperand getLeftOperand() {
    return leftOperand;
  }

  public void setLeftOperand(DataComparisonExpressionOperand leftOperand) {
    this.leftOperand = leftOperand;
  }

  /**
   * The right operand.
   */
  public DataComparisonExpressionOperand getRightOperand() {
    return rightOperand;
  }

  public void setRightOperand(DataComparisonExpressionOperand rightOperand) {
    this.rightOperand = rightOperand;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionComparison{operator='" + operator + "', leftOperand='" + leftOperand + "', rightOperand='" + rightOperand + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionComparison that = (DataComparisonExpressionComparison) o;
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
     * The comparison operator to use.
     */
    private DataComparisonExpressionComparisonOperator operator;

    /**
     * The left operand.
     */
    private DataComparisonExpressionOperand leftOperand;

    /**
     * The right operand.
     */
    private DataComparisonExpressionOperand rightOperand;

    public DataComparisonExpressionComparison build() {
      DataComparisonExpressionComparison result = new DataComparisonExpressionComparison();
      result.operator = this.operator;
      result.leftOperand = this.leftOperand;
      result.rightOperand = this.rightOperand;
      return result;
    }

    /**
     * The comparison operator to use.
     */
    public Builder operator(DataComparisonExpressionComparisonOperator operator) {
      this.operator = operator;
      return this;
    }

    /**
     * The left operand.
     */
    public Builder leftOperand(DataComparisonExpressionOperand leftOperand) {
      this.leftOperand = leftOperand;
      return this;
    }

    /**
     * The right operand.
     */
    public Builder rightOperand(DataComparisonExpressionOperand rightOperand) {
      this.rightOperand = rightOperand;
      return this;
    }
  }
}
