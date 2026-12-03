package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ExportAccessControlCounts {
  private int grants;

  private int groups;

  private int shares;

  private int masks;

  private int filters;

  public ExportAccessControlCounts() {
  }

  public ExportAccessControlCounts(int grants, int groups, int shares, int masks, int filters) {
    this.grants = grants;
    this.groups = groups;
    this.shares = shares;
    this.masks = masks;
    this.filters = filters;
  }

  public int getGrants() {
    return grants;
  }

  public void setGrants(int grants) {
    this.grants = grants;
  }

  public int getGroups() {
    return groups;
  }

  public void setGroups(int groups) {
    this.groups = groups;
  }

  public int getShares() {
    return shares;
  }

  public void setShares(int shares) {
    this.shares = shares;
  }

  public int getMasks() {
    return masks;
  }

  public void setMasks(int masks) {
    this.masks = masks;
  }

  public int getFilters() {
    return filters;
  }

  public void setFilters(int filters) {
    this.filters = filters;
  }

  @Override
  public String toString() {
    return "ExportAccessControlCounts{grants='" + grants + "', groups='" + groups + "', shares='" + shares + "', masks='" + masks + "', filters='" + filters + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportAccessControlCounts that = (ExportAccessControlCounts) o;
    return grants == that.grants &&
        groups == that.groups &&
        shares == that.shares &&
        masks == that.masks &&
        filters == that.filters;
  }

  @Override
  public int hashCode() {
    return Objects.hash(grants, groups, shares, masks, filters);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private int grants;

    private int groups;

    private int shares;

    private int masks;

    private int filters;

    public ExportAccessControlCounts build() {
      ExportAccessControlCounts result = new ExportAccessControlCounts();
      result.grants = this.grants;
      result.groups = this.groups;
      result.shares = this.shares;
      result.masks = this.masks;
      result.filters = this.filters;
      return result;
    }

    public Builder grants(int grants) {
      this.grants = grants;
      return this;
    }

    public Builder groups(int groups) {
      this.groups = groups;
      return this;
    }

    public Builder shares(int shares) {
      this.shares = shares;
      return this;
    }

    public Builder masks(int masks) {
      this.masks = masks;
      return this;
    }

    public Builder filters(int filters) {
      this.filters = filters;
      return this;
    }
  }
}
