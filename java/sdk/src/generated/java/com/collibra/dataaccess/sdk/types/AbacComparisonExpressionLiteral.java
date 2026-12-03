package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to represent a literal value. Exactly one of the fields should be specified.
 */
@Generated
public class AbacComparisonExpressionLiteral {
  /**
   * A boolean value.
   */
  private Boolean bool;

  /**
   * A string value.
   */
  private String string;

  /**
   * A string list value.
   */
  private List<String> stringList;

  public AbacComparisonExpressionLiteral() {
  }

  public AbacComparisonExpressionLiteral(Boolean bool, String string, List<String> stringList) {
    this.bool = bool;
    this.string = string;
    this.stringList = stringList;
  }

  /**
   * A boolean value.
   */
  public Boolean getBool() {
    return bool;
  }

  public void setBool(Boolean bool) {
    this.bool = bool;
  }

  /**
   * A string value.
   */
  public String getString() {
    return string;
  }

  public void setString(String string) {
    this.string = string;
  }

  /**
   * A string list value.
   */
  public List<String> getStringList() {
    return stringList;
  }

  public void setStringList(List<String> stringList) {
    this.stringList = stringList;
  }

  @Override
  public String toString() {
    return "AbacComparisonExpressionLiteral{bool='" + bool + "', string='" + string + "', stringList='" + stringList + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AbacComparisonExpressionLiteral that = (AbacComparisonExpressionLiteral) o;
    return Objects.equals(bool, that.bool) &&
        Objects.equals(string, that.string) &&
        Objects.equals(stringList, that.stringList);
  }

  @Override
  public int hashCode() {
    return Objects.hash(bool, string, stringList);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * A boolean value.
     */
    private Boolean bool;

    /**
     * A string value.
     */
    private String string;

    /**
     * A string list value.
     */
    private List<String> stringList;

    public AbacComparisonExpressionLiteral build() {
      AbacComparisonExpressionLiteral result = new AbacComparisonExpressionLiteral();
      result.bool = this.bool;
      result.string = this.string;
      result.stringList = this.stringList;
      return result;
    }

    /**
     * A boolean value.
     */
    public Builder bool(Boolean bool) {
      this.bool = bool;
      return this;
    }

    /**
     * A string value.
     */
    public Builder string(String string) {
      this.string = string;
      return this;
    }

    /**
     * A string list value.
     */
    public Builder stringList(List<String> stringList) {
      this.stringList = stringList;
      return this;
    }
  }
}
