package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * A population split into the part that is active and the part that is not. What active means depends
 * on the field returning this — see each one.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class InactiveAndTotal implements InactiveAndTotalResult {
  /**
   * total minus active.
   */
  private int inactive;

  private int active;

  private int total;

  public InactiveAndTotal() {
  }

  public InactiveAndTotal(int inactive, int active, int total) {
    this.inactive = inactive;
    this.active = active;
    this.total = total;
  }

  /**
   * total minus active.
   */
  public int getInactive() {
    return inactive;
  }

  public void setInactive(int inactive) {
    this.inactive = inactive;
  }

  public int getActive() {
    return active;
  }

  public void setActive(int active) {
    this.active = active;
  }

  public int getTotal() {
    return total;
  }

  public void setTotal(int total) {
    this.total = total;
  }

  @Override
  public String toString() {
    return "InactiveAndTotal{inactive='" + inactive + "', active='" + active + "', total='" + total + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    InactiveAndTotal that = (InactiveAndTotal) o;
    return inactive == that.inactive &&
        active == that.active &&
        total == that.total;
  }

  @Override
  public int hashCode() {
    return Objects.hash(inactive, active, total);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * total minus active.
     */
    private int inactive;

    private int active;

    private int total;

    public InactiveAndTotal build() {
      InactiveAndTotal result = new InactiveAndTotal();
      result.inactive = this.inactive;
      result.active = this.active;
      result.total = this.total;
      return result;
    }

    /**
     * total minus active.
     */
    public Builder inactive(int inactive) {
      this.inactive = inactive;
      return this;
    }

    public Builder active(int active) {
      this.active = active;
      return this;
    }

    public Builder total(int total) {
      this.total = total;
      return this;
    }
  }
}
