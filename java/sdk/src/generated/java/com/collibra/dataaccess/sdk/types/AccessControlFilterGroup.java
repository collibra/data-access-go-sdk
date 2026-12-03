package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlFilterGroup {
  private AccessControl filter;

  private Boolean applicable;

  /**
   * The filter rules of `filter` where the beneficiary (from the parent filterGroups query) is a beneficiary, taking group and access control inheritance into account. Inheritance through deleted or inactive access controls is ignored.
   */
  private AccessControlConnectionResult applicableFilterRules;

  /**
   * The tables in scope (descendants of the queried data object) that this filter applies to.
   */
  private DataObjectConnectionResult tables;

  public AccessControlFilterGroup() {
  }

  public AccessControlFilterGroup(AccessControl filter, Boolean applicable,
      AccessControlConnectionResult applicableFilterRules, DataObjectConnectionResult tables) {
    this.filter = filter;
    this.applicable = applicable;
    this.applicableFilterRules = applicableFilterRules;
    this.tables = tables;
  }

  public AccessControl getFilter() {
    return filter;
  }

  public void setFilter(AccessControl filter) {
    this.filter = filter;
  }

  public Boolean getApplicable() {
    return applicable;
  }

  public void setApplicable(Boolean applicable) {
    this.applicable = applicable;
  }

  /**
   * The filter rules of `filter` where the beneficiary (from the parent filterGroups query) is a beneficiary, taking group and access control inheritance into account. Inheritance through deleted or inactive access controls is ignored.
   */
  public AccessControlConnectionResult getApplicableFilterRules() {
    return applicableFilterRules;
  }

  public void setApplicableFilterRules(AccessControlConnectionResult applicableFilterRules) {
    this.applicableFilterRules = applicableFilterRules;
  }

  /**
   * The tables in scope (descendants of the queried data object) that this filter applies to.
   */
  public DataObjectConnectionResult getTables() {
    return tables;
  }

  public void setTables(DataObjectConnectionResult tables) {
    this.tables = tables;
  }

  @Override
  public String toString() {
    return "AccessControlFilterGroup{filter='" + filter + "', applicable='" + applicable + "', applicableFilterRules='" + applicableFilterRules + "', tables='" + tables + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFilterGroup that = (AccessControlFilterGroup) o;
    return Objects.equals(filter, that.filter) &&
        Objects.equals(applicable, that.applicable) &&
        Objects.equals(applicableFilterRules, that.applicableFilterRules) &&
        Objects.equals(tables, that.tables);
  }

  @Override
  public int hashCode() {
    return Objects.hash(filter, applicable, applicableFilterRules, tables);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControl filter;

    private Boolean applicable;

    /**
     * The filter rules of `filter` where the beneficiary (from the parent filterGroups query) is a beneficiary, taking group and access control inheritance into account. Inheritance through deleted or inactive access controls is ignored.
     */
    private AccessControlConnectionResult applicableFilterRules;

    /**
     * The tables in scope (descendants of the queried data object) that this filter applies to.
     */
    private DataObjectConnectionResult tables;

    public AccessControlFilterGroup build() {
      AccessControlFilterGroup result = new AccessControlFilterGroup();
      result.filter = this.filter;
      result.applicable = this.applicable;
      result.applicableFilterRules = this.applicableFilterRules;
      result.tables = this.tables;
      return result;
    }

    public Builder filter(AccessControl filter) {
      this.filter = filter;
      return this;
    }

    public Builder applicable(Boolean applicable) {
      this.applicable = applicable;
      return this;
    }

    /**
     * The filter rules of `filter` where the beneficiary (from the parent filterGroups query) is a beneficiary, taking group and access control inheritance into account. Inheritance through deleted or inactive access controls is ignored.
     */
    public Builder applicableFilterRules(AccessControlConnectionResult applicableFilterRules) {
      this.applicableFilterRules = applicableFilterRules;
      return this;
    }

    /**
     * The tables in scope (descendants of the queried data object) that this filter applies to.
     */
    public Builder tables(DataObjectConnectionResult tables) {
      this.tables = tables;
      return this;
    }
  }
}
