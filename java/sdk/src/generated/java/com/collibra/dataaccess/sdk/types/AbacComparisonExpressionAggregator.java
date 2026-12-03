package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents an aggregator boolean expression with a single operator (e.g. `X AND Y AND Z`).
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AbacComparisonExpressionAggregator implements AbacComparisonExpression {
  /**
   * The aggregator operator to use.
   */
  private BinaryExpressionAggregatorOperator operator;

  /**
   * The list of operands to combine with the operator.
   */
  private List<AbacComparisonExpression> operands;

  public AbacComparisonExpressionAggregator() {
  }

  public AbacComparisonExpressionAggregator(BinaryExpressionAggregatorOperator operator,
      List<AbacComparisonExpression> operands) {
    this.operator = operator;
    this.operands = operands;
  }

  /**
   * The aggregator operator to use.
   */
  public BinaryExpressionAggregatorOperator getOperator() {
    return operator;
  }

  public void setOperator(BinaryExpressionAggregatorOperator operator) {
    this.operator = operator;
  }

  /**
   * The list of operands to combine with the operator.
   */
  public List<AbacComparisonExpression> getOperands() {
    return operands;
  }

  public void setOperands(List<AbacComparisonExpression> operands) {
    this.operands = operands;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionAggregator{operator='" + operator + "', operands='" + operands + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionAggregator that = (AbacComparisonExpressionAggregator) o;
    return Objects.equals(operator, that.operator) &&
        Objects.equals(operands, that.operands);
  }

  @Override
  public int hashCode() {
    return Objects.hash(operator, operands);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The aggregator operator to use.
     */
    private BinaryExpressionAggregatorOperator operator;

    /**
     * The list of operands to combine with the operator.
     */
    private List<AbacComparisonExpression> operands;

    public AbacComparisonExpressionAggregator build() {
      AbacComparisonExpressionAggregator result = new AbacComparisonExpressionAggregator();
      result.operator = this.operator;
      result.operands = this.operands;
      return result;
    }

    /**
     * The aggregator operator to use.
     */
    public Builder operator(BinaryExpressionAggregatorOperator operator) {
      this.operator = operator;
      return this;
    }

    /**
     * The list of operands to combine with the operator.
     */
    public Builder operands(List<AbacComparisonExpression> operands) {
      this.operands = operands;
      return this;
    }
  }
}
