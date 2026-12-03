package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Represents a literal of type string list.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AbacComparisonExpressionStringListLiteral implements AbacComparisonExpressionOperand {
  private List<String> value;

  public AbacComparisonExpressionStringListLiteral() {
  }

  public AbacComparisonExpressionStringListLiteral(List<String> value) {
    this.value = value;
  }

  public List<String> getValue() {
    return value;
  }

  public void setValue(List<String> value) {
    this.value = value;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionStringListLiteral{value='" + value + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionStringListLiteral that = (AbacComparisonExpressionStringListLiteral) o;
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
    private List<String> value;

    public AbacComparisonExpressionStringListLiteral build() {
      AbacComparisonExpressionStringListLiteral result = new AbacComparisonExpressionStringListLiteral();
      result.value = this.value;
      return result;
    }

    public Builder value(List<String> value) {
      this.value = value;
      return this;
    }
  }
}
