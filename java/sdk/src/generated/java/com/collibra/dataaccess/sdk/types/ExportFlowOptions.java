package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class ExportFlowOptions {
  private Boolean onlyOutOfSync = false;

  /**
   * The access control actions of which the exporting connector understands diff-based WHO exports: who then only holds the beneficiaries to add. Grant also covers grant variations and delegated roles, and Filter covers its rules. A connector that lists an action must keep its own state for rebuilding such an object. Unset or empty means none.
   */
  private List<AccessControlAction> diffExportActions;

  public ExportFlowOptions() {
  }

  public ExportFlowOptions(Boolean onlyOutOfSync, List<AccessControlAction> diffExportActions) {
    this.onlyOutOfSync = onlyOutOfSync;
    this.diffExportActions = diffExportActions;
  }

  public Boolean getOnlyOutOfSync() {
    return onlyOutOfSync;
  }

  public void setOnlyOutOfSync(Boolean onlyOutOfSync) {
    this.onlyOutOfSync = onlyOutOfSync;
  }

  /**
   * The access control actions of which the exporting connector understands diff-based WHO exports: who then only holds the beneficiaries to add. Grant also covers grant variations and delegated roles, and Filter covers its rules. A connector that lists an action must keep its own state for rebuilding such an object. Unset or empty means none.
   */
  public List<AccessControlAction> getDiffExportActions() {
    return diffExportActions;
  }

  public void setDiffExportActions(List<AccessControlAction> diffExportActions) {
    this.diffExportActions = diffExportActions;
  }

  @Override
  public String toString() {
    return "ExportFlowOptions{onlyOutOfSync='" + onlyOutOfSync + "', diffExportActions='" + diffExportActions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportFlowOptions that = (ExportFlowOptions) o;
    return Objects.equals(onlyOutOfSync, that.onlyOutOfSync) &&
        Objects.equals(diffExportActions, that.diffExportActions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(onlyOutOfSync, diffExportActions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Boolean onlyOutOfSync = false;

    /**
     * The access control actions of which the exporting connector understands diff-based WHO exports: who then only holds the beneficiaries to add. Grant also covers grant variations and delegated roles, and Filter covers its rules. A connector that lists an action must keep its own state for rebuilding such an object. Unset or empty means none.
     */
    private List<AccessControlAction> diffExportActions;

    public ExportFlowOptions build() {
      ExportFlowOptions result = new ExportFlowOptions();
      result.onlyOutOfSync = this.onlyOutOfSync;
      result.diffExportActions = this.diffExportActions;
      return result;
    }

    public Builder onlyOutOfSync(Boolean onlyOutOfSync) {
      this.onlyOutOfSync = onlyOutOfSync;
      return this;
    }

    /**
     * The access control actions of which the exporting connector understands diff-based WHO exports: who then only holds the beneficiaries to add. Grant also covers grant variations and delegated roles, and Filter covers its rules. A connector that lists an action must keep its own state for rebuilding such an object. Unset or empty means none.
     */
    public Builder diffExportActions(List<AccessControlAction> diffExportActions) {
      this.diffExportActions = diffExportActions;
      return this;
    }
  }
}
