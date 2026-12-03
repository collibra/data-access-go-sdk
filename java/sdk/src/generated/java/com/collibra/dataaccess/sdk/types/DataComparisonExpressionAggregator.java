package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents an aggregator boolean expression with a single operator (e.g. `X OR Y OR Z`).
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataComparisonExpressionAggregator implements DataComparisonExpression {
  /**
   * The aggregator operator to use.
   */
  private BinaryExpressionAggregatorOperator operator;

  /**
   * The list of operands to combine with the operator.
   */
  private List<DataComparisonExpression> operands;

  public DataComparisonExpressionAggregator() {
  }

  public DataComparisonExpressionAggregator(BinaryExpressionAggregatorOperator operator,
      List<DataComparisonExpression> operands) {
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
  public List<DataComparisonExpression> getOperands() {
    return operands;
  }

  public void setOperands(List<DataComparisonExpression> operands) {
    this.operands = operands;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionAggregator{operator='" + operator + "', operands='" + operands + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionAggregator that = (DataComparisonExpressionAggregator) o;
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
    private List<DataComparisonExpression> operands;

    public DataComparisonExpressionAggregator build() {
      DataComparisonExpressionAggregator result = new DataComparisonExpressionAggregator();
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
    public Builder operands(List<DataComparisonExpression> operands) {
      this.operands = operands;
      return this;
    }
  }
}
