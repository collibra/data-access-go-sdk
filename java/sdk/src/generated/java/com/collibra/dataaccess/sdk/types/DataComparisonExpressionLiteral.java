package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Double;
import java.lang.Integer;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.Objects;

/**
 * Input object to represent a literal value. Exactly one of the fields should be specified.
 */
@Generated
public class DataComparisonExpressionLiteral {
  /**
   * A boolean value.
   */
  private Boolean bool;

  /**
   * An integer value.
   */
  private Integer _int;

  /**
   * A float value
   */
  private Double _float;

  /**
   * A string value.
   */
  private String str;

  /**
   * A timestamp value.
   */
  private Instant timestamp;

  public DataComparisonExpressionLiteral() {
  }

  public DataComparisonExpressionLiteral(Boolean bool, Integer _int, Double _float, String str,
      Instant timestamp) {
    this.bool = bool;
    this._int = _int;
    this._float = _float;
    this.str = str;
    this.timestamp = timestamp;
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
   * An integer value.
   */
  public Integer getInt() {
    return _int;
  }

  public void setInt(Integer _int) {
    this._int = _int;
  }

  /**
   * A float value
   */
  public Double getFloat() {
    return _float;
  }

  public void setFloat(Double _float) {
    this._float = _float;
  }

  /**
   * A string value.
   */
  public String getStr() {
    return str;
  }

  public void setStr(String str) {
    this.str = str;
  }

  /**
   * A timestamp value.
   */
  public Instant getTimestamp() {
    return timestamp;
  }

  public void setTimestamp(Instant timestamp) {
    this.timestamp = timestamp;
  }

  @Override
  public String toString() {
    return "DataComparisonExpressionLiteral{bool='" + bool + "', int='" + _int + "', float='" + _float + "', str='" + str + "', timestamp='" + timestamp + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataComparisonExpressionLiteral that = (DataComparisonExpressionLiteral) o;
    return Objects.equals(bool, that.bool) &&
        Objects.equals(_int, that._int) &&
        Objects.equals(_float, that._float) &&
        Objects.equals(str, that.str) &&
        Objects.equals(timestamp, that.timestamp);
  }

  @Override
  public int hashCode() {
    return Objects.hash(bool, _int, _float, str, timestamp);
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
     * An integer value.
     */
    private Integer _int;

    /**
     * A float value
     */
    private Double _float;

    /**
     * A string value.
     */
    private String str;

    /**
     * A timestamp value.
     */
    private Instant timestamp;

    public DataComparisonExpressionLiteral build() {
      DataComparisonExpressionLiteral result = new DataComparisonExpressionLiteral();
      result.bool = this.bool;
      result._int = this._int;
      result._float = this._float;
      result.str = this.str;
      result.timestamp = this.timestamp;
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
     * An integer value.
     */
    public Builder _int(Integer _int) {
      this._int = _int;
      return this;
    }

    /**
     * A float value
     */
    public Builder _float(Double _float) {
      this._float = _float;
      return this;
    }

    /**
     * A string value.
     */
    public Builder str(String str) {
      this.str = str;
      return this;
    }

    /**
     * A timestamp value.
     */
    public Builder timestamp(Instant timestamp) {
      this.timestamp = timestamp;
      return this;
    }
  }
}
