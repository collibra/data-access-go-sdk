package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Represents a timestamp literal.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DataComparisonExpressionTimestampLiteral implements DataComparisonExpressionOperand {
  private Instant value;

  public DataComparisonExpressionTimestampLiteral() {
  }

  public DataComparisonExpressionTimestampLiteral(Instant value) {
    this.value = value;
  }

  public Instant getValue() {
    return value;
  }

  public void setValue(Instant value) {
    this.value = value;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionTimestampLiteral{value='" + value + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionTimestampLiteral that = (DataComparisonExpressionTimestampLiteral) o;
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
    private Instant value;

    public DataComparisonExpressionTimestampLiteral build() {
      DataComparisonExpressionTimestampLiteral result = new DataComparisonExpressionTimestampLiteral();
      result.value = this.value;
      return result;
    }

    public Builder value(Instant value) {
      this.value = value;
      return this;
    }
  }
}
