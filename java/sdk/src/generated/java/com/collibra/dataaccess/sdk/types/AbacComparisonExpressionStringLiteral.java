package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Represents a literal of type string.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AbacComparisonExpressionStringLiteral implements AbacComparisonExpressionOperand {
  private String value;

  public AbacComparisonExpressionStringLiteral() {
  }

  public AbacComparisonExpressionStringLiteral(String value) {
    this.value = value;
  }

  public String getValue() {
    return value;
  }

  public void setValue(String value) {
    this.value = value;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionStringLiteral{value='" + value + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionStringLiteral that = (AbacComparisonExpressionStringLiteral) o;
    return Objects.equals(value, that.value);
  }

  @Override
  public int hashCode() {
    return Objects.hash(value);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String value;

    public AbacComparisonExpressionStringLiteral build() {
      AbacComparisonExpressionStringLiteral result = new AbacComparisonExpressionStringLiteral();
      result.value = this.value;
      return result;
    }

    public Builder value(String value) {
      this.value = value;
      return this;
    }
  }
}
