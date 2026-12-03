package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input object selecting the WHAT parts to copy when duplicating an access control.
 */
@Generated
public class DuplicateAccessControlWhatInput {
  /**
   * Copy the static WHAT data objects.
   */
  private boolean dataObjects = false;

  /**
   * Copy the WHAT ABAC rules.
   */
  private boolean whatDynamicRule = false;

  /**
   * Copy the roles in the WHAT.
   */
  private boolean roles = false;

  /**
   * Copy the column masks in the WHAT.
   */
  private boolean columnMasks = false;

  /**
   * Copy the row filters in the WHAT.
   */
  private boolean rowFilters = false;

  public DuplicateAccessControlWhatInput() {
  }

  public DuplicateAccessControlWhatInput(boolean dataObjects, boolean whatDynamicRule,
      boolean roles, boolean columnMasks, boolean rowFilters) {
    this.dataObjects = dataObjects;
    this.whatDynamicRule = whatDynamicRule;
    this.roles = roles;
    this.columnMasks = columnMasks;
    this.rowFilters = rowFilters;
  }

  /**
   * Copy the static WHAT data objects.
   */
  public boolean getDataObjects() {
    return dataObjects;
  }

  public void setDataObjects(boolean dataObjects) {
    this.dataObjects = dataObjects;
  }

  /**
   * Copy the WHAT ABAC rules.
   */
  public boolean getWhatDynamicRule() {
    return whatDynamicRule;
  }

  public void setWhatDynamicRule(boolean whatDynamicRule) {
    this.whatDynamicRule = whatDynamicRule;
  }

  /**
   * Copy the roles in the WHAT.
   */
  public boolean getRoles() {
    return roles;
  }

  public void setRoles(boolean roles) {
    this.roles = roles;
  }

  /**
   * Copy the column masks in the WHAT.
   */
  public boolean getColumnMasks() {
    return columnMasks;
  }

  public void setColumnMasks(boolean columnMasks) {
    this.columnMasks = columnMasks;
  }

  /**
   * Copy the row filters in the WHAT.
   */
  public boolean getRowFilters() {
    return rowFilters;
  }

  public void setRowFilters(boolean rowFilters) {
    this.rowFilters = rowFilters;
  }

  @Override
  public String toString() {
    return "DuplicateAccessControlWhatInput{dataObjects='" + dataObjects + "', whatDynamicRule='" + whatDynamicRule + "', roles='" + roles + "', columnMasks='" + columnMasks + "', rowFilters='" + rowFilters + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DuplicateAccessControlWhatInput that = (DuplicateAccessControlWhatInput) o;
    return dataObjects == that.dataObjects &&
        whatDynamicRule == that.whatDynamicRule &&
        roles == that.roles &&
        columnMasks == that.columnMasks &&
        rowFilters == that.rowFilters;
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataObjects, whatDynamicRule, roles, columnMasks, rowFilters);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Copy the static WHAT data objects.
     */
    private boolean dataObjects = false;

    /**
     * Copy the WHAT ABAC rules.
     */
    private boolean whatDynamicRule = false;

    /**
     * Copy the roles in the WHAT.
     */
    private boolean roles = false;

    /**
     * Copy the column masks in the WHAT.
     */
    private boolean columnMasks = false;

    /**
     * Copy the row filters in the WHAT.
     */
    private boolean rowFilters = false;

    public DuplicateAccessControlWhatInput build() {
      DuplicateAccessControlWhatInput result = new DuplicateAccessControlWhatInput();
      result.dataObjects = this.dataObjects;
      result.whatDynamicRule = this.whatDynamicRule;
      result.roles = this.roles;
      result.columnMasks = this.columnMasks;
      result.rowFilters = this.rowFilters;
      return result;
    }

    /**
     * Copy the static WHAT data objects.
     */
    public Builder dataObjects(boolean dataObjects) {
      this.dataObjects = dataObjects;
      return this;
    }

    /**
     * Copy the WHAT ABAC rules.
     */
    public Builder whatDynamicRule(boolean whatDynamicRule) {
      this.whatDynamicRule = whatDynamicRule;
      return this;
    }

    /**
     * Copy the roles in the WHAT.
     */
    public Builder roles(boolean roles) {
      this.roles = roles;
      return this;
    }

    /**
     * Copy the column masks in the WHAT.
     */
    public Builder columnMasks(boolean columnMasks) {
      this.columnMasks = columnMasks;
      return this;
    }

    /**
     * Copy the row filters in the WHAT.
     */
    public Builder rowFilters(boolean rowFilters) {
      this.rowFilters = rowFilters;
      return this;
    }
  }
}
