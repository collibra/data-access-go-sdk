package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlMaskDetail {
  private DataObject column;

  private AccessControl mask;

  private Boolean unmasked;

  public AccessControlMaskDetail() {
  }

  public AccessControlMaskDetail(DataObject column, AccessControl mask, Boolean unmasked) {
    this.column = column;
    this.mask = mask;
    this.unmasked = unmasked;
  }

  public DataObject getColumn() {
    return column;
  }

  public void setColumn(DataObject column) {
    this.column = column;
  }

  public AccessControl getMask() {
    return mask;
  }

  public void setMask(AccessControl mask) {
    this.mask = mask;
  }

  public Boolean getUnmasked() {
    return unmasked;
  }

  public void setUnmasked(Boolean unmasked) {
    this.unmasked = unmasked;
  }

  @Override
  public String toString() {
    return "AccessControlMaskDetail{column='" + column + "', mask='" + mask + "', unmasked='" + unmasked + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlMaskDetail that = (AccessControlMaskDetail) o;
    return Objects.equals(column, that.column) &&
        Objects.equals(mask, that.mask) &&
        Objects.equals(unmasked, that.unmasked);
  }

  @Override
  public int hashCode() {
    return Objects.hash(column, mask, unmasked);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private DataObject column;

    private AccessControl mask;

    private Boolean unmasked;

    public AccessControlMaskDetail build() {
      AccessControlMaskDetail result = new AccessControlMaskDetail();
      result.column = this.column;
      result.mask = this.mask;
      result.unmasked = this.unmasked;
      return result;
    }

    public Builder column(DataObject column) {
      this.column = column;
      return this;
    }

    public Builder mask(AccessControl mask) {
      this.mask = mask;
      return this;
    }

    public Builder unmasked(Boolean unmasked) {
      this.unmasked = unmasked;
      return this;
    }
  }
}
