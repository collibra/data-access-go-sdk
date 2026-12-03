package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a single simple comparison expression (i.e. `field=value`)
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AbacComparisonExpressionComparison implements AbacComparisonExpression {
  /**
   * The comparison operator to use
   */
  private AbacComparisonExpressionComparisonOperator operator;

  /**
   * The field to compare the value with.
   */
  private String leftOperand;

  /**
   * The right operand.
   */
  private AbacComparisonExpressionOperand rightOperand;

  public AbacComparisonExpressionComparison() {
  }

  public AbacComparisonExpressionComparison(AbacComparisonExpressionComparisonOperator operator,
      String leftOperand, AbacComparisonExpressionOperand rightOperand) {
    this.operator = operator;
    this.leftOperand = leftOperand;
    this.rightOperand = rightOperand;
  }

  /**
   * The comparison operator to use
   */
  public AbacComparisonExpressionComparisonOperator getOperator() {
    return operator;
  }

  public void setOperator(AbacComparisonExpressionComparisonOperator operator) {
    this.operator = operator;
  }

  /**
   * The field to compare the value with.
   */
  public String getLeftOperand() {
    return leftOperand;
  }

  public void setLeftOperand(String leftOperand) {
    this.leftOperand = leftOperand;
  }

  /**
   * The right operand.
   */
  public AbacComparisonExpressionOperand getRightOperand() {
    return rightOperand;
  }

  public void setRightOperand(AbacComparisonExpressionOperand rightOperand) {
    this.rightOperand = rightOperand;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionComparison{operator='" + operator + "', leftOperand='" + leftOperand + "', rightOperand='" + rightOperand + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionComparison that = (AbacComparisonExpressionComparison) o;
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
     * The comparison operator to use
     */
    private AbacComparisonExpressionComparisonOperator operator;

    /**
     * The field to compare the value with.
     */
    private String leftOperand;

    /**
     * The right operand.
     */
    private AbacComparisonExpressionOperand rightOperand;

    public AbacComparisonExpressionComparison build() {
      AbacComparisonExpressionComparison result = new AbacComparisonExpressionComparison();
      result.operator = this.operator;
      result.leftOperand = this.leftOperand;
      result.rightOperand = this.rightOperand;
      return result;
    }

    /**
     * The comparison operator to use
     */
    public Builder operator(AbacComparisonExpressionComparisonOperator operator) {
      this.operator = operator;
      return this;
    }

    /**
     * The field to compare the value with.
     */
    public Builder leftOperand(String leftOperand) {
      this.leftOperand = leftOperand;
      return this;
    }

    /**
     * The right operand.
     */
    public Builder rightOperand(AbacComparisonExpressionOperand rightOperand) {
      this.rightOperand = rightOperand;
      return this;
    }
  }
}
