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
public class ExportAccessControl implements ExportedItem {
  private String id;

  private String name;

  private String description;

  private String namingHint;

  private String externalId;

  private ExportWhoItem who;

  /**
   * FULL: who is every beneficiary. DIFF: who is only the beneficiaries the connector is not yet guaranteed to have; deletedWho is unchanged.
   */
  private ExportMode whoExportMode;

  private ExportWhoItem deletedWho;

  private AccessControlAction action;

  private boolean delete;

  private boolean whoLocked;

  private boolean whatLocked;

  private boolean inheritanceLocked;

  private boolean deleteLocked;

  private String actualName;

  private List<ExportWhatItem> what;

  private List<ExportWhatItem> deleteWhat;

  private String type;

  private String filterCriteria;

  private String policyRule;

  private String commonDataObject;

  private List<ExportOwner> owners;

  public ExportAccessControl() {
  }

  public ExportAccessControl(String id, String name, String description, String namingHint,
      String externalId, ExportWhoItem who, ExportMode whoExportMode, ExportWhoItem deletedWho,
      AccessControlAction action, boolean delete, boolean whoLocked, boolean whatLocked,
      boolean inheritanceLocked, boolean deleteLocked, String actualName, List<ExportWhatItem> what,
      List<ExportWhatItem> deleteWhat, String type, String filterCriteria, String policyRule,
      String commonDataObject, List<ExportOwner> owners) {
    this.id = id;
    this.name = name;
    this.description = description;
    this.namingHint = namingHint;
    this.externalId = externalId;
    this.who = who;
    this.whoExportMode = whoExportMode;
    this.deletedWho = deletedWho;
    this.action = action;
    this.delete = delete;
    this.whoLocked = whoLocked;
    this.whatLocked = whatLocked;
    this.inheritanceLocked = inheritanceLocked;
    this.deleteLocked = deleteLocked;
    this.actualName = actualName;
    this.what = what;
    this.deleteWhat = deleteWhat;
    this.type = type;
    this.filterCriteria = filterCriteria;
    this.policyRule = policyRule;
    this.commonDataObject = commonDataObject;
    this.owners = owners;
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

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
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

  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  public boolean getDelete() {
    return delete;
  }

  public void setDelete(boolean delete) {
    this.delete = delete;
  }

  public boolean getWhoLocked() {
    return whoLocked;
  }

  public void setWhoLocked(boolean whoLocked) {
    this.whoLocked = whoLocked;
  }

  public boolean getWhatLocked() {
    return whatLocked;
  }

  public void setWhatLocked(boolean whatLocked) {
    this.whatLocked = whatLocked;
  }

  public boolean getInheritanceLocked() {
    return inheritanceLocked;
  }

  public void setInheritanceLocked(boolean inheritanceLocked) {
    this.inheritanceLocked = inheritanceLocked;
  }

  public boolean getDeleteLocked() {
    return deleteLocked;
  }

  public void setDeleteLocked(boolean deleteLocked) {
    this.deleteLocked = deleteLocked;
  }

  public String getActualName() {
    return actualName;
  }

  public void setActualName(String actualName) {
    this.actualName = actualName;
  }

  public List<ExportWhatItem> getWhat() {
    return what;
  }

  public void setWhat(List<ExportWhatItem> what) {
    this.what = what;
  }

  public List<ExportWhatItem> getDeleteWhat() {
    return deleteWhat;
  }

  public void setDeleteWhat(List<ExportWhatItem> deleteWhat) {
    this.deleteWhat = deleteWhat;
  }

  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  public String getFilterCriteria() {
    return filterCriteria;
  }

  public void setFilterCriteria(String filterCriteria) {
    this.filterCriteria = filterCriteria;
  }

  public String getPolicyRule() {
    return policyRule;
  }

  public void setPolicyRule(String policyRule) {
    this.policyRule = policyRule;
  }

  public String getCommonDataObject() {
    return commonDataObject;
  }

  public void setCommonDataObject(String commonDataObject) {
    this.commonDataObject = commonDataObject;
  }

  public List<ExportOwner> getOwners() {
    return owners;
  }

  public void setOwners(List<ExportOwner> owners) {
    this.owners = owners;
  }

  @Override
  public String toString() {
    return "ExportAccessControl{id='" + id + "', name='" + name + "', description='" + description + "', namingHint='" + namingHint + "', externalId='" + externalId + "', who='" + who + "', whoExportMode='" + whoExportMode + "', deletedWho='" + deletedWho + "', action='" + action + "', delete='" + delete + "', whoLocked='" + whoLocked + "', whatLocked='" + whatLocked + "', inheritanceLocked='" + inheritanceLocked + "', deleteLocked='" + deleteLocked + "', actualName='" + actualName + "', what='" + what + "', deleteWhat='" + deleteWhat + "', type='" + type + "', filterCriteria='" + filterCriteria + "', policyRule='" + policyRule + "', commonDataObject='" + commonDataObject + "', owners='" + owners + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ExportAccessControl that = (ExportAccessControl) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(namingHint, that.namingHint) &&
        Objects.equals(externalId, that.externalId) &&
        Objects.equals(who, that.who) &&
        Objects.equals(whoExportMode, that.whoExportMode) &&
        Objects.equals(deletedWho, that.deletedWho) &&
        Objects.equals(action, that.action) &&
        delete == that.delete &&
        whoLocked == that.whoLocked &&
        whatLocked == that.whatLocked &&
        inheritanceLocked == that.inheritanceLocked &&
        deleteLocked == that.deleteLocked &&
        Objects.equals(actualName, that.actualName) &&
        Objects.equals(what, that.what) &&
        Objects.equals(deleteWhat, that.deleteWhat) &&
        Objects.equals(type, that.type) &&
        Objects.equals(filterCriteria, that.filterCriteria) &&
        Objects.equals(policyRule, that.policyRule) &&
        Objects.equals(commonDataObject, that.commonDataObject) &&
        Objects.equals(owners, that.owners);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, description, namingHint, externalId, who, whoExportMode, deletedWho, action, delete, whoLocked, whatLocked, inheritanceLocked, deleteLocked, actualName, what, deleteWhat, type, filterCriteria, policyRule, commonDataObject, owners);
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

    private String externalId;

    private ExportWhoItem who;

    /**
     * FULL: who is every beneficiary. DIFF: who is only the beneficiaries the connector is not yet guaranteed to have; deletedWho is unchanged.
     */
    private ExportMode whoExportMode;

    private ExportWhoItem deletedWho;

    private AccessControlAction action;

    private boolean delete;

    private boolean whoLocked;

    private boolean whatLocked;

    private boolean inheritanceLocked;

    private boolean deleteLocked;

    private String actualName;

    private List<ExportWhatItem> what;

    private List<ExportWhatItem> deleteWhat;

    private String type;

    private String filterCriteria;

    private String policyRule;

    private String commonDataObject;

    private List<ExportOwner> owners;

    public ExportAccessControl build() {
      ExportAccessControl result = new ExportAccessControl();
      result.id = this.id;
      result.name = this.name;
      result.description = this.description;
      result.namingHint = this.namingHint;
      result.externalId = this.externalId;
      result.who = this.who;
      result.whoExportMode = this.whoExportMode;
      result.deletedWho = this.deletedWho;
      result.action = this.action;
      result.delete = this.delete;
      result.whoLocked = this.whoLocked;
      result.whatLocked = this.whatLocked;
      result.inheritanceLocked = this.inheritanceLocked;
      result.deleteLocked = this.deleteLocked;
      result.actualName = this.actualName;
      result.what = this.what;
      result.deleteWhat = this.deleteWhat;
      result.type = this.type;
      result.filterCriteria = this.filterCriteria;
      result.policyRule = this.policyRule;
      result.commonDataObject = this.commonDataObject;
      result.owners = this.owners;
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

    public Builder externalId(String externalId) {
      this.externalId = externalId;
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

    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    public Builder delete(boolean delete) {
      this.delete = delete;
      return this;
    }

    public Builder whoLocked(boolean whoLocked) {
      this.whoLocked = whoLocked;
      return this;
    }

    public Builder whatLocked(boolean whatLocked) {
      this.whatLocked = whatLocked;
      return this;
    }

    public Builder inheritanceLocked(boolean inheritanceLocked) {
      this.inheritanceLocked = inheritanceLocked;
      return this;
    }

    public Builder deleteLocked(boolean deleteLocked) {
      this.deleteLocked = deleteLocked;
      return this;
    }

    public Builder actualName(String actualName) {
      this.actualName = actualName;
      return this;
    }

    public Builder what(List<ExportWhatItem> what) {
      this.what = what;
      return this;
    }

    public Builder deleteWhat(List<ExportWhatItem> deleteWhat) {
      this.deleteWhat = deleteWhat;
      return this;
    }

    public Builder type(String type) {
      this.type = type;
      return this;
    }

    public Builder filterCriteria(String filterCriteria) {
      this.filterCriteria = filterCriteria;
      return this;
    }

    public Builder policyRule(String policyRule) {
      this.policyRule = policyRule;
      return this;
    }

    public Builder commonDataObject(String commonDataObject) {
      this.commonDataObject = commonDataObject;
      return this;
    }

    public Builder owners(List<ExportOwner> owners) {
      this.owners = owners;
      return this;
    }
  }
}
