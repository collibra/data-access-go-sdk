package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to create an aggregator expression (e.g. `X OR Y OR Z`).
 */
@Generated
public class DataComparisonExpressionAggregatorInput {
  /**
   * The operator to use.
   */
  private BinaryExpressionAggregatorOperator operator;

  /**
   * The operands which will be combined with the operator.
   */
  private List<DataComparisonExpressionInput> operands;

  public DataComparisonExpressionAggregatorInput() {
  }

  public DataComparisonExpressionAggregatorInput(BinaryExpressionAggregatorOperator operator,
      List<DataComparisonExpressionInput> operands) {
    this.operator = operator;
    this.operands = operands;
  }

  /**
   * The operator to use.
   */
  public BinaryExpressionAggregatorOperator getOperator() {
    return operator;
  }

  public void setOperator(BinaryExpressionAggregatorOperator operator) {
    this.operator = operator;
  }

  /**
   * The operands which will be combined with the operator.
   */
  public List<DataComparisonExpressionInput> getOperands() {
    return operands;
  }

  public void setOperands(List<DataComparisonExpressionInput> operands) {
    this.operands = operands;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionAggregatorInput{operator='" + operator + "', operands='" + operands + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionAggregatorInput that = (DataComparisonExpressionAggregatorInput) o;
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
     * The operator to use.
     */
    private BinaryExpressionAggregatorOperator operator;

    /**
     * The operands which will be combined with the operator.
     */
    private List<DataComparisonExpressionInput> operands;

    public DataComparisonExpressionAggregatorInput build() {
      DataComparisonExpressionAggregatorInput result = new DataComparisonExpressionAggregatorInput();
      result.operator = this.operator;
      result.operands = this.operands;
      return result;
    }

    /**
     * The operator to use.
     */
    public Builder operator(BinaryExpressionAggregatorOperator operator) {
      this.operator = operator;
      return this;
    }

    /**
     * The operands which will be combined with the operator.
     */
    public Builder operands(List<DataComparisonExpressionInput> operands) {
      this.operands = operands;
      return this;
    }
  }
}
