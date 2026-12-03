package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object to represent an operand. Exactly one of the fields should be specified.
 */
@Generated
public class DataComparisonExpressionOperandInput {
  /**
   * A reference to a data object.
   */
  private DataComparisonExpressionReferenceInput reference;

  /**
   * A literal.
   */
  private DataComparisonExpressionLiteral literal;

  public DataComparisonExpressionOperandInput() {
  }

  public DataComparisonExpressionOperandInput(DataComparisonExpressionReferenceInput reference,
      DataComparisonExpressionLiteral literal) {
    this.reference = reference;
    this.literal = literal;
  }

  /**
   * A reference to a data object.
   */
  public DataComparisonExpressionReferenceInput getReference() {
    return reference;
  }

  public void setReference(DataComparisonExpressionReferenceInput reference) {
    this.reference = reference;
  }

  /**
   * A literal.
   */
  public DataComparisonExpressionLiteral getLiteral() {
    return literal;
  }

  public void setLiteral(DataComparisonExpressionLiteral literal) {
    this.literal = literal;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionOperandInput{reference='" + reference + "', literal='" + literal + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionOperandInput that = (DataComparisonExpressionOperandInput) o;
    return Objects.equals(reference, that.reference) &&
        Objects.equals(literal, that.literal);
  }

  @Override
  public int hashCode() {
    return Objects.hash(reference, literal);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * A reference to a data object.
     */
    private DataComparisonExpressionReferenceInput reference;

    /**
     * A literal.
     */
    private DataComparisonExpressionLiteral literal;

    public DataComparisonExpressionOperandInput build() {
      DataComparisonExpressionOperandInput result = new DataComparisonExpressionOperandInput();
      result.reference = this.reference;
      result.literal = this.literal;
      return result;
    }

    /**
     * A reference to a data object.
     */
    public Builder reference(DataComparisonExpressionReferenceInput reference) {
      this.reference = reference;
      return this;
    }

    /**
     * A literal.
     */
    public Builder literal(DataComparisonExpressionLiteral literal) {
      this.literal = literal;
      return this;
    }
  }
}
