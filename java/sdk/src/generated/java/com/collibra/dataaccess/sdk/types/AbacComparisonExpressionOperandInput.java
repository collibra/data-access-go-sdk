package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to represent an operand.
 */
@Generated
public class AbacComparisonExpressionOperandInput {
  /**
   * The literal value of the operand.
   */
  private AbacComparisonExpressionLiteral literal;

  public AbacComparisonExpressionOperandInput() {
  }

  public AbacComparisonExpressionOperandInput(AbacComparisonExpressionLiteral literal) {
    this.literal = literal;
  }

  /**
   * The literal value of the operand.
   */
  public AbacComparisonExpressionLiteral getLiteral() {
    return literal;
  }

  public void setLiteral(AbacComparisonExpressionLiteral literal) {
    this.literal = literal;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionOperandInput{literal='" + literal + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionOperandInput that = (AbacComparisonExpressionOperandInput) o;
    return Objects.equals(literal, that.literal);
  }

  @Override
  public int hashCode() {
    return Objects.hash(literal);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The literal value of the operand.
     */
    private AbacComparisonExpressionLiteral literal;

    public AbacComparisonExpressionOperandInput build() {
      AbacComparisonExpressionOperandInput result = new AbacComparisonExpressionOperandInput();
      result.literal = this.literal;
      return result;
    }

    /**
     * The literal value of the operand.
     */
    public Builder literal(AbacComparisonExpressionLiteral literal) {
      this.literal = literal;
      return this;
    }
  }
}
