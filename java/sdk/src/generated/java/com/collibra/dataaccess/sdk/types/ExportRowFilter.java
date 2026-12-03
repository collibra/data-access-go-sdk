package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class ExportRowFilter implements ExportedItem {
  private List<ExportRowFilterTableReference> tableReferences;

  private boolean delete;

  private List<ExportFilterDetails> rowFilterDetails;

  private List<ExportFilterRule> rules;

  private List<ExportDeletedFilterRule> deletedRules;

  public ExportRowFilter() {
  }

  public ExportRowFilter(List<ExportRowFilterTableReference> tableReferences, boolean delete,
      List<ExportFilterDetails> rowFilterDetails, List<ExportFilterRule> rules,
      List<ExportDeletedFilterRule> deletedRules) {
    this.tableReferences = tableReferences;
    this.delete = delete;
    this.rowFilterDetails = rowFilterDetails;
    this.rules = rules;
    this.deletedRules = deletedRules;
  }

  public List<ExportRowFilterTableReference> getTableReferences() {
    return tableReferences;
  }

  public void setTableReferences(List<ExportRowFilterTableReference> tableReferences) {
    this.tableReferences = tableReferences;
  }

  public boolean getDelete() {
    return delete;
  }

  public void setDelete(boolean delete) {
    this.delete = delete;
  }

  public List<ExportFilterDetails> getRowFilterDetails() {
    return rowFilterDetails;
  }

  public void setRowFilterDetails(List<ExportFilterDetails> rowFilterDetails) {
    this.rowFilterDetails = rowFilterDetails;
  }

  public List<ExportFilterRule> getRules() {
    return rules;
  }

  public void setRules(List<ExportFilterRule> rules) {
    this.rules = rules;
  }

  public List<ExportDeletedFilterRule> getDeletedRules() {
    return deletedRules;
  }

  public void setDeletedRules(List<ExportDeletedFilterRule> deletedRules) {
    this.deletedRules = deletedRules;
  }

  @Override
  public String toString() {
    return "ExportRowFilter{tableReferences='" + tableReferences + "', delete='" + delete + "', rowFilterDetails='" + rowFilterDetails + "', rules='" + rules + "', deletedRules='" + deletedRules + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportRowFilter that = (ExportRowFilter) o;
    return Objects.equals(tableReferences, that.tableReferences) &&
        delete == that.delete &&
        Objects.equals(rowFilterDetails, that.rowFilterDetails) &&
        Objects.equals(rules, that.rules) &&
        Objects.equals(deletedRules, that.deletedRules);
  }

  @Override
  public int hashCode() {
    return Objects.hash(tableReferences, delete, rowFilterDetails, rules, deletedRules);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<ExportRowFilterTableReference> tableReferences;

    private boolean delete;

    private List<ExportFilterDetails> rowFilterDetails;

    private List<ExportFilterRule> rules;

    private List<ExportDeletedFilterRule> deletedRules;

    public ExportRowFilter build() {
      ExportRowFilter result = new ExportRowFilter();
      result.tableReferences = this.tableReferences;
      result.delete = this.delete;
      result.rowFilterDetails = this.rowFilterDetails;
      result.rules = this.rules;
      result.deletedRules = this.deletedRules;
      return result;
    }

    public Builder tableReferences(List<ExportRowFilterTableReference> tableReferences) {
      this.tableReferences = tableReferences;
      return this;
    }

    public Builder delete(boolean delete) {
      this.delete = delete;
      return this;
    }

    public Builder rowFilterDetails(List<ExportFilterDetails> rowFilterDetails) {
      this.rowFilterDetails = rowFilterDetails;
      return this;
    }

    public Builder rules(List<ExportFilterRule> rules) {
      this.rules = rules;
      return this;
    }

    public Builder deletedRules(List<ExportDeletedFilterRule> deletedRules) {
      this.deletedRules = deletedRules;
      return this;
    }
  }
}
