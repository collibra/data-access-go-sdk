package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to create a comparison expression. Exactly one of the fields should be specific, depending on the type.
 */
@Generated
public class DataComparisonExpressionInput {
  /**
   * In case you want to simply have a boolean literal to determine the outcome.
   */
  private Boolean literal;

  /**
   * To specify a single comparison (e.g. `field < value`).
   */
  private DataComparisonExpressionComparisonInput comparison;

  /**
   * To specify an aggregator expression (e.g. `X OR Y OR Z`).
   */
  private DataComparisonExpressionAggregatorInput aggregator;

  /**
   * To specify a unary expression (e.g. `NOT X`).
   */
  private DataComparisonExpressionUnaryExpressionInput unaryExpression;

  public DataComparisonExpressionInput() {
  }

  public DataComparisonExpressionInput(Boolean literal,
      DataComparisonExpressionComparisonInput comparison,
      DataComparisonExpressionAggregatorInput aggregator,
      DataComparisonExpressionUnaryExpressionInput unaryExpression) {
    this.literal = literal;
    this.comparison = comparison;
    this.aggregator = aggregator;
    this.unaryExpression = unaryExpression;
  }

  /**
   * In case you want to simply have a boolean literal to determine the outcome.
   */
  public Boolean getLiteral() {
    return literal;
  }

  public void setLiteral(Boolean literal) {
    this.literal = literal;
  }

  /**
   * To specify a single comparison (e.g. `field < value`).
   */
  public DataComparisonExpressionComparisonInput getComparison() {
    return comparison;
  }

  public void setComparison(DataComparisonExpressionComparisonInput comparison) {
    this.comparison = comparison;
  }

  /**
   * To specify an aggregator expression (e.g. `X OR Y OR Z`).
   */
  public DataComparisonExpressionAggregatorInput getAggregator() {
    return aggregator;
  }

  public void setAggregator(DataComparisonExpressionAggregatorInput aggregator) {
    this.aggregator = aggregator;
  }

  /**
   * To specify a unary expression (e.g. `NOT X`).
   */
  public DataComparisonExpressionUnaryExpressionInput getUnaryExpression() {
    return unaryExpression;
  }

  public void setUnaryExpression(DataComparisonExpressionUnaryExpressionInput unaryExpression) {
    this.unaryExpression = unaryExpression;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionInput{literal='" + literal + "', comparison='" + comparison + "', aggregator='" + aggregator + "', unaryExpression='" + unaryExpression + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionInput that = (DataComparisonExpressionInput) o;
    return Objects.equals(literal, that.literal) &&
        Objects.equals(comparison, that.comparison) &&
        Objects.equals(aggregator, that.aggregator) &&
        Objects.equals(unaryExpression, that.unaryExpression);
  }

  @Override
  public int hashCode() {
    return Objects.hash(literal, comparison, aggregator, unaryExpression);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * In case you want to simply have a boolean literal to determine the outcome.
     */
    private Boolean literal;

    /**
     * To specify a single comparison (e.g. `field < value`).
     */
    private DataComparisonExpressionComparisonInput comparison;

    /**
     * To specify an aggregator expression (e.g. `X OR Y OR Z`).
     */
    private DataComparisonExpressionAggregatorInput aggregator;

    /**
     * To specify a unary expression (e.g. `NOT X`).
     */
    private DataComparisonExpressionUnaryExpressionInput unaryExpression;

    public DataComparisonExpressionInput build() {
      DataComparisonExpressionInput result = new DataComparisonExpressionInput();
      result.literal = this.literal;
      result.comparison = this.comparison;
      result.aggregator = this.aggregator;
      result.unaryExpression = this.unaryExpression;
      return result;
    }

    /**
     * In case you want to simply have a boolean literal to determine the outcome.
     */
    public Builder literal(Boolean literal) {
      this.literal = literal;
      return this;
    }

    /**
     * To specify a single comparison (e.g. `field < value`).
     */
    public Builder comparison(DataComparisonExpressionComparisonInput comparison) {
      this.comparison = comparison;
      return this;
    }

    /**
     * To specify an aggregator expression (e.g. `X OR Y OR Z`).
     */
    public Builder aggregator(DataComparisonExpressionAggregatorInput aggregator) {
      this.aggregator = aggregator;
      return this;
    }

    /**
     * To specify a unary expression (e.g. `NOT X`).
     */
    public Builder unaryExpression(DataComparisonExpressionUnaryExpressionInput unaryExpression) {
      this.unaryExpression = unaryExpression;
      return this;
    }
  }
}
