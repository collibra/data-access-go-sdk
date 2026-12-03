package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessControlFilterDetail {
  private DataObject table;

  private AccessControl filter;

  private Boolean applicable;

  /**
   * The filter rules of `filter` where the beneficiary (from the parent filterDetails query) is a beneficiary, taking group and access control inheritance into account. Inheritance through deleted or inactive access controls is ignored.
   */
  private AccessControlConnectionResult applicableFilterRules;

  public AccessControlFilterDetail() {
  }

  public AccessControlFilterDetail(DataObject table, AccessControl filter, Boolean applicable,
      AccessControlConnectionResult applicableFilterRules) {
    this.table = table;
    this.filter = filter;
    this.applicable = applicable;
    this.applicableFilterRules = applicableFilterRules;
  }

  public DataObject getTable() {
    return table;
  }

  public void setTable(DataObject table) {
    this.table = table;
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
   * The filter rules of `filter` where the beneficiary (from the parent filterDetails query) is a beneficiary, taking group and access control inheritance into account. Inheritance through deleted or inactive access controls is ignored.
   */
  public AccessControlConnectionResult getApplicableFilterRules() {
    return applicableFilterRules;
  }

  public void setApplicableFilterRules(AccessControlConnectionResult applicableFilterRules) {
    this.applicableFilterRules = applicableFilterRules;
  }

  @Override
  public String toString() {
    return "AccessControlFilterDetail{table='" + table + "', filter='" + filter + "', applicable='" + applicable + "', applicableFilterRules='" + applicableFilterRules + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlFilterDetail that = (AccessControlFilterDetail) o;
    return Objects.equals(table, that.table) &&
        Objects.equals(filter, that.filter) &&
        Objects.equals(applicable, that.applicable) &&
        Objects.equals(applicableFilterRules, that.applicableFilterRules);
  }

  @Override
  public int hashCode() {
    return Objects.hash(table, filter, applicable, applicableFilterRules);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private DataObject table;

    private AccessControl filter;

    private Boolean applicable;

    /**
     * The filter rules of `filter` where the beneficiary (from the parent filterDetails query) is a beneficiary, taking group and access control inheritance into account. Inheritance through deleted or inactive access controls is ignored.
     */
    private AccessControlConnectionResult applicableFilterRules;

    public AccessControlFilterDetail build() {
      AccessControlFilterDetail result = new AccessControlFilterDetail();
      result.table = this.table;
      result.filter = this.filter;
      result.applicable = this.applicable;
      result.applicableFilterRules = this.applicableFilterRules;
      return result;
    }

    public Builder table(DataObject table) {
      this.table = table;
      return this;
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
     * The filter rules of `filter` where the beneficiary (from the parent filterDetails query) is a beneficiary, taking group and access control inheritance into account. Inheritance through deleted or inactive access controls is ignored.
     */
    public Builder applicableFilterRules(AccessControlConnectionResult applicableFilterRules) {
      this.applicableFilterRules = applicableFilterRules;
      return this;
    }
  }
}
