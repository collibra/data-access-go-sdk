package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ExportFilterRule {
  private String id;

  private String name;

  private String description;

  private String namingHint;

  private String rowFilterId;

  private String externalId;

  private String filterCriteria;

  private String policy;

  private ExportWhoItem who;

  /**
   * FULL: who is every beneficiary. DIFF: who is only the beneficiaries the connector is not yet guaranteed to have; deletedWho is unchanged.
   */
  private ExportMode whoExportMode;

  private ExportWhoItem deletedWho;

  public ExportFilterRule() {
  }

  public ExportFilterRule(String id, String name, String description, String namingHint,
      String rowFilterId, String externalId, String filterCriteria, String policy,
      ExportWhoItem who, ExportMode whoExportMode, ExportWhoItem deletedWho) {
    this.id = id;
    this.name = name;
    this.description = description;
    this.namingHint = namingHint;
    this.rowFilterId = rowFilterId;
    this.externalId = externalId;
    this.filterCriteria = filterCriteria;
    this.policy = policy;
    this.who = who;
    this.whoExportMode = whoExportMode;
    this.deletedWho = deletedWho;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public String getNamingHint() {
    return namingHint;
  }

  public void setNamingHint(String namingHint) {
    this.namingHint = namingHint;
  }

  public String getRowFilterId() {
    return rowFilterId;
  }

  public void setRowFilterId(String rowFilterId) {
    this.rowFilterId = rowFilterId;
  }

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  public String getFilterCriteria() {
    return filterCriteria;
  }

  public void setFilterCriteria(String filterCriteria) {
    this.filterCriteria = filterCriteria;
  }

  public String getPolicy() {
    return policy;
  }

  public void setPolicy(String policy) {
    this.policy = policy;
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

  @Override
  public String toString() {
    return "ExportFilterRule{id='" + id + "', name='" + name + "', description='" + description + "', namingHint='" + namingHint + "', rowFilterId='" + rowFilterId + "', externalId='" + externalId + "', filterCriteria='" + filterCriteria + "', policy='" + policy + "', who='" + who + "', whoExportMode='" + whoExportMode + "', deletedWho='" + deletedWho + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportFilterRule that = (ExportFilterRule) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(namingHint, that.namingHint) &&
        Objects.equals(rowFilterId, that.rowFilterId) &&
        Objects.equals(externalId, that.externalId) &&
        Objects.equals(filterCriteria, that.filterCriteria) &&
        Objects.equals(policy, that.policy) &&
        Objects.equals(who, that.who) &&
        Objects.equals(whoExportMode, that.whoExportMode) &&
        Objects.equals(deletedWho, that.deletedWho);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, description, namingHint, rowFilterId, externalId, filterCriteria, policy, who, whoExportMode, deletedWho);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private String name;

    private String description;

    private String namingHint;

    private String rowFilterId;

    private String externalId;

    private String filterCriteria;

    private String policy;

    private ExportWhoItem who;

    /**
     * FULL: who is every beneficiary. DIFF: who is only the beneficiaries the connector is not yet guaranteed to have; deletedWho is unchanged.
     */
    private ExportMode whoExportMode;

    private ExportWhoItem deletedWho;

    public ExportFilterRule build() {
      ExportFilterRule result = new ExportFilterRule();
      result.id = this.id;
      result.name = this.name;
      result.description = this.description;
      result.namingHint = this.namingHint;
      result.rowFilterId = this.rowFilterId;
      result.externalId = this.externalId;
      result.filterCriteria = this.filterCriteria;
      result.policy = this.policy;
      result.who = this.who;
      result.whoExportMode = this.whoExportMode;
      result.deletedWho = this.deletedWho;
      return result;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder namingHint(String namingHint) {
      this.namingHint = namingHint;
      return this;
    }

    public Builder rowFilterId(String rowFilterId) {
      this.rowFilterId = rowFilterId;
      return this;
    }

    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }

    public Builder filterCriteria(String filterCriteria) {
      this.filterCriteria = filterCriteria;
      return this;
    }

    public Builder policy(String policy) {
      this.policy = policy;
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
  }
}
