package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to create an ABAC expression. Exactly one of the fields should be specified, depending on the type.
 */
@Generated
public class AbacComparisonExpressionInput {
  /**
   * In case you want to simply have a boolean literal to determine the outcome.
   */
  private Boolean literal;

  /**
   * To specify a single comparison (e.g. `field < value`).
   */
  private AbacComparisonExpressionComparisonInput comparison;

  /**
   * To specify an aggregator expression (e.g. `X OR Y OR Z`).
   */
  private AbacComparisonExpressionAggregatorInput aggregator;

  /**
   * To specify a unary expression (e.g. `NOT X`).
   */
  private AbacComparisonExpressionUnaryExpressionInput unaryExpression;

  public AbacComparisonExpressionInput() {
  }

  public AbacComparisonExpressionInput(Boolean literal,
      AbacComparisonExpressionComparisonInput comparison,
      AbacComparisonExpressionAggregatorInput aggregator,
      AbacComparisonExpressionUnaryExpressionInput unaryExpression) {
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
  public AbacComparisonExpressionComparisonInput getComparison() {
    return comparison;
  }

  public void setComparison(AbacComparisonExpressionComparisonInput comparison) {
    this.comparison = comparison;
  }

  /**
   * To specify an aggregator expression (e.g. `X OR Y OR Z`).
   */
  public AbacComparisonExpressionAggregatorInput getAggregator() {
    return aggregator;
  }

  public void setAggregator(AbacComparisonExpressionAggregatorInput aggregator) {
    this.aggregator = aggregator;
  }

  /**
   * To specify a unary expression (e.g. `NOT X`).
   */
  public AbacComparisonExpressionUnaryExpressionInput getUnaryExpression() {
    return unaryExpression;
  }

  public void setUnaryExpression(AbacComparisonExpressionUnaryExpressionInput unaryExpression) {
    this.unaryExpression = unaryExpression;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionInput{literal='" + literal + "', comparison='" + comparison + "', aggregator='" + aggregator + "', unaryExpression='" + unaryExpression + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionInput that = (AbacComparisonExpressionInput) o;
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
    private AbacComparisonExpressionComparisonInput comparison;

    /**
     * To specify an aggregator expression (e.g. `X OR Y OR Z`).
     */
    private AbacComparisonExpressionAggregatorInput aggregator;

    /**
     * To specify a unary expression (e.g. `NOT X`).
     */
    private AbacComparisonExpressionUnaryExpressionInput unaryExpression;

    public AbacComparisonExpressionInput build() {
      AbacComparisonExpressionInput result = new AbacComparisonExpressionInput();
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
    public Builder comparison(AbacComparisonExpressionComparisonInput comparison) {
      this.comparison = comparison;
      return this;
    }

    /**
     * To specify an aggregator expression (e.g. `X OR Y OR Z`).
     */
    public Builder aggregator(AbacComparisonExpressionAggregatorInput aggregator) {
      this.aggregator = aggregator;
      return this;
    }

    /**
     * To specify a unary expression (e.g. `NOT X`).
     */
    public Builder unaryExpression(AbacComparisonExpressionUnaryExpressionInput unaryExpression) {
      this.unaryExpression = unaryExpression;
      return this;
    }
  }
}
