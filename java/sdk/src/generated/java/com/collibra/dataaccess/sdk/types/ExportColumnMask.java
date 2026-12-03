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
public class ExportColumnMask implements ExportedItem {
  private List<ExportColumnMaskReference> columnMaskReferences;

  private ExportWhoItem who;

  /**
   * FULL: who is every beneficiary. DIFF: who is only the beneficiaries the connector is not yet guaranteed to have; deletedWho is unchanged.
   */
  private ExportMode whoExportMode;

  private ExportWhoItem deletedWho;

  private boolean delete;

  private ExportMaskDetails maskDetails;

  public ExportColumnMask() {
  }

  public ExportColumnMask(List<ExportColumnMaskReference> columnMaskReferences, ExportWhoItem who,
      ExportMode whoExportMode, ExportWhoItem deletedWho, boolean delete,
      ExportMaskDetails maskDetails) {
    this.columnMaskReferences = columnMaskReferences;
    this.who = who;
    this.whoExportMode = whoExportMode;
    this.deletedWho = deletedWho;
    this.delete = delete;
    this.maskDetails = maskDetails;
  }

  public List<ExportColumnMaskReference> getColumnMaskReferences() {
    return columnMaskReferences;
  }

  public void setColumnMaskReferences(List<ExportColumnMaskReference> columnMaskReferences) {
    this.columnMaskReferences = columnMaskReferences;
  }

  public ExportWhoItem getWho() {
    return who;
  }

  public void setWho(ExportWhoItem who) {
    this.who = who;
  }

  /**
   * FULL: who is every beneficiary. DIFF: who is only the beneficiaries the connector is not yet guaranteed to have; deletedWho is unchanged.
   */
  public ExportMode getWhoExportMode() {
    return whoExportMode;
  }

  public void setWhoExportMode(ExportMode whoExportMode) {
    this.whoExportMode = whoExportMode;
  }

  public ExportWhoItem getDeletedWho() {
    return deletedWho;
  }

  public void setDeletedWho(ExportWhoItem deletedWho) {
    this.deletedWho = deletedWho;
  }

  public boolean getDelete() {
    return delete;
  }

  public void setDelete(boolean delete) {
    this.delete = delete;
  }

  public ExportMaskDetails getMaskDetails() {
    return maskDetails;
  }

  public void setMaskDetails(ExportMaskDetails maskDetails) {
    this.maskDetails = maskDetails;
  }

  @Override
  public String toString() {
    return "ExportColumnMask{columnMaskReferences='" + columnMaskReferences + "', who='" + who + "', whoExportMode='" + whoExportMode + "', deletedWho='" + deletedWho + "', delete='" + delete + "', maskDetails='" + maskDetails + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportColumnMask that = (ExportColumnMask) o;
    return Objects.equals(columnMaskReferences, that.columnMaskReferences) &&
        Objects.equals(who, that.who) &&
        Objects.equals(whoExportMode, that.whoExportMode) &&
        Objects.equals(deletedWho, that.deletedWho) &&
        delete == that.delete &&
        Objects.equals(maskDetails, that.maskDetails);
  }

  @Override
  public int hashCode() {
    return Objects.hash(columnMaskReferences, who, whoExportMode, deletedWho, delete, maskDetails);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<ExportColumnMaskReference> columnMaskReferences;

    private ExportWhoItem who;

    /**
     * FULL: who is every beneficiary. DIFF: who is only the beneficiaries the connector is not yet guaranteed to have; deletedWho is unchanged.
     */
    private ExportMode whoExportMode;

    private ExportWhoItem deletedWho;

    private boolean delete;

    private ExportMaskDetails maskDetails;

    public ExportColumnMask build() {
      ExportColumnMask result = new ExportColumnMask();
      result.columnMaskReferences = this.columnMaskReferences;
      result.who = this.who;
      result.whoExportMode = this.whoExportMode;
      result.deletedWho = this.deletedWho;
      result.delete = this.delete;
      result.maskDetails = this.maskDetails;
      return result;
    }

    public Builder columnMaskReferences(List<ExportColumnMaskReference> columnMaskReferences) {
      this.columnMaskReferences = columnMaskReferences;
      return this;
    }

    public Builder who(ExportWhoItem who) {
      this.who = who;
      return this;
    }

    /**
     * FULL: who is every beneficiary. DIFF: who is only the beneficiaries the connector is not yet guaranteed to have; deletedWho is unchanged.
     */
    public Builder whoExportMode(ExportMode whoExportMode) {
      this.whoExportMode = whoExportMode;
      return this;
    }

    public Builder deletedWho(ExportWhoItem deletedWho) {
      this.deletedWho = deletedWho;
      return this;
    }

    public Builder delete(boolean delete) {
      this.delete = delete;
      return this;
    }

    public Builder maskDetails(ExportMaskDetails maskDetails) {
      this.maskDetails = maskDetails;
      return this;
    }
  }
}
