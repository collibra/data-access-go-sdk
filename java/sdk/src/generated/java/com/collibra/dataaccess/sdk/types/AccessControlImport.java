package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class AccessControlImport {
  private String externalId;

  private String name;

  private String namingHint = "";

  private String type;

  private AccessControlAction action;

  private String policy;

  private WhoItemImport who = new WhoItemImport();

  private boolean whoUnknown = false;

  private boolean whatUnknown = false;

  /**
   * When set, all WHO items (users, access controls and data share recipients) are sent as separate upsertAccessControlWho commands followed by accessControlFinished with who set, and who is ignored.
   */
  private Boolean whoStreamed;

  private boolean notInternalizable = false;

  private boolean whoLocked = false;

  private String whoLockedReason;

  private boolean inheritanceLocked = false;

  private String inheritanceLockedReason;

  private boolean whatLocked = false;

  private String whatLockedReason;

  private boolean nameLocked = false;

  private String nameLockedReason;

  private boolean deleteLocked = false;

  private String deleteLockedReason;

  private boolean ownersLocked = false;

  private String ownersLockedReason;

  private String actualName;

  private boolean incomplete = false;

  private List<TagImport> tags;

  private String commonWhatDataObject;

  private List<ScimAssignmentInput> scimAssignments;

  public AccessControlImport() {
  }

  public AccessControlImport(String externalId, String name, String namingHint, String type,
      AccessControlAction action, String policy, WhoItemImport who, boolean whoUnknown,
      boolean whatUnknown, Boolean whoStreamed, boolean notInternalizable, boolean whoLocked,
      String whoLockedReason, boolean inheritanceLocked, String inheritanceLockedReason,
      boolean whatLocked, String whatLockedReason, boolean nameLocked, String nameLockedReason,
      boolean deleteLocked, String deleteLockedReason, boolean ownersLocked,
      String ownersLockedReason, String actualName, boolean incomplete, List<TagImport> tags,
      String commonWhatDataObject, List<ScimAssignmentInput> scimAssignments) {
    this.externalId = externalId;
    this.name = name;
    this.namingHint = namingHint;
    this.type = type;
    this.action = action;
    this.policy = policy;
    this.who = who;
    this.whoUnknown = whoUnknown;
    this.whatUnknown = whatUnknown;
    this.whoStreamed = whoStreamed;
    this.notInternalizable = notInternalizable;
    this.whoLocked = whoLocked;
    this.whoLockedReason = whoLockedReason;
    this.inheritanceLocked = inheritanceLocked;
    this.inheritanceLockedReason = inheritanceLockedReason;
    this.whatLocked = whatLocked;
    this.whatLockedReason = whatLockedReason;
    this.nameLocked = nameLocked;
    this.nameLockedReason = nameLockedReason;
    this.deleteLocked = deleteLocked;
    this.deleteLockedReason = deleteLockedReason;
    this.ownersLocked = ownersLocked;
    this.ownersLockedReason = ownersLockedReason;
    this.actualName = actualName;
    this.incomplete = incomplete;
    this.tags = tags;
    this.commonWhatDataObject = commonWhatDataObject;
    this.scimAssignments = scimAssignments;
  }

  public String getExternalId() {
    return externalId;
  }

  public void setExternalId(String externalId) {
    this.externalId = externalId;
  }

  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  public String getNamingHint() {
    return namingHint;
  }

  public void setNamingHint(String namingHint) {
    this.namingHint = namingHint;
  }

  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  public String getPolicy() {
    return policy;
  }

  public void setPolicy(String policy) {
    this.policy = policy;
  }

  public WhoItemImport getWho() {
    return who;
  }

  public void setWho(WhoItemImport who) {
    this.who = who;
  }

  public boolean getWhoUnknown() {
    return whoUnknown;
  }

  public void setWhoUnknown(boolean whoUnknown) {
    this.whoUnknown = whoUnknown;
  }

  public boolean getWhatUnknown() {
    return whatUnknown;
  }

  public void setWhatUnknown(boolean whatUnknown) {
    this.whatUnknown = whatUnknown;
  }

  /**
   * When set, all WHO items (users, access controls and data share recipients) are sent as separate upsertAccessControlWho commands followed by accessControlFinished with who set, and who is ignored.
   */
  public Boolean getWhoStreamed() {
    return whoStreamed;
  }

  public void setWhoStreamed(Boolean whoStreamed) {
    this.whoStreamed = whoStreamed;
  }

  public boolean getNotInternalizable() {
    return notInternalizable;
  }

  public void setNotInternalizable(boolean notInternalizable) {
    this.notInternalizable = notInternalizable;
  }

  public boolean getWhoLocked() {
    return whoLocked;
  }

  public void setWhoLocked(boolean whoLocked) {
    this.whoLocked = whoLocked;
  }

  public String getWhoLockedReason() {
    return whoLockedReason;
  }

  public void setWhoLockedReason(String whoLockedReason) {
    this.whoLockedReason = whoLockedReason;
  }

  public boolean getInheritanceLocked() {
    return inheritanceLocked;
  }

  public void setInheritanceLocked(boolean inheritanceLocked) {
    this.inheritanceLocked = inheritanceLocked;
  }

  public String getInheritanceLockedReason() {
    return inheritanceLockedReason;
  }

  public void setInheritanceLockedReason(String inheritanceLockedReason) {
    this.inheritanceLockedReason = inheritanceLockedReason;
  }

  public boolean getWhatLocked() {
    return whatLocked;
  }

  public void setWhatLocked(boolean whatLocked) {
    this.whatLocked = whatLocked;
  }

  public String getWhatLockedReason() {
    return whatLockedReason;
  }

  public void setWhatLockedReason(String whatLockedReason) {
    this.whatLockedReason = whatLockedReason;
  }

  public boolean getNameLocked() {
    return nameLocked;
  }

  public void setNameLocked(boolean nameLocked) {
    this.nameLocked = nameLocked;
  }

  public String getNameLockedReason() {
    return nameLockedReason;
  }

  public void setNameLockedReason(String nameLockedReason) {
    this.nameLockedReason = nameLockedReason;
  }

  public boolean getDeleteLocked() {
    return deleteLocked;
  }

  public void setDeleteLocked(boolean deleteLocked) {
    this.deleteLocked = deleteLocked;
  }

  public String getDeleteLockedReason() {
    return deleteLockedReason;
  }

  public void setDeleteLockedReason(String deleteLockedReason) {
    this.deleteLockedReason = deleteLockedReason;
  }

  public boolean getOwnersLocked() {
    return ownersLocked;
  }

  public void setOwnersLocked(boolean ownersLocked) {
    this.ownersLocked = ownersLocked;
  }

  public String getOwnersLockedReason() {
    return ownersLockedReason;
  }

  public void setOwnersLockedReason(String ownersLockedReason) {
    this.ownersLockedReason = ownersLockedReason;
  }

  public String getActualName() {
    return actualName;
  }

  public void setActualName(String actualName) {
    this.actualName = actualName;
  }

  public boolean getIncomplete() {
    return incomplete;
  }

  public void setIncomplete(boolean incomplete) {
    this.incomplete = incomplete;
  }

  public List<TagImport> getTags() {
    return tags;
  }

  public void setTags(List<TagImport> tags) {
    this.tags = tags;
  }

  public String getCommonWhatDataObject() {
    return commonWhatDataObject;
  }

  public void setCommonWhatDataObject(String commonWhatDataObject) {
    this.commonWhatDataObject = commonWhatDataObject;
  }

  public List<ScimAssignmentInput> getScimAssignments() {
    return scimAssignments;
  }

  public void setScimAssignments(List<ScimAssignmentInput> scimAssignments) {
    this.scimAssignments = scimAssignments;
  }

  @Override
  public String toString() {
    return "AccessControlImport{externalId='" + externalId + "', name='" + name + "', namingHint='" + namingHint + "', type='" + type + "', action='" + action + "', policy='" + policy + "', who='" + who + "', whoUnknown='" + whoUnknown + "', whatUnknown='" + whatUnknown + "', whoStreamed='" + whoStreamed + "', notInternalizable='" + notInternalizable + "', whoLocked='" + whoLocked + "', whoLockedReason='" + whoLockedReason + "', inheritanceLocked='" + inheritanceLocked + "', inheritanceLockedReason='" + inheritanceLockedReason + "', whatLocked='" + whatLocked + "', whatLockedReason='" + whatLockedReason + "', nameLocked='" + nameLocked + "', nameLockedReason='" + nameLockedReason + "', deleteLocked='" + deleteLocked + "', deleteLockedReason='" + deleteLockedReason + "', ownersLocked='" + ownersLocked + "', ownersLockedReason='" + ownersLockedReason + "', actualName='" + actualName + "', incomplete='" + incomplete + "', tags='" + tags + "', commonWhatDataObject='" + commonWhatDataObject + "', scimAssignments='" + scimAssignments + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlImport that = (AccessControlImport) o;
    return Objects.equals(externalId, that.externalId) &&
        Objects.equals(name, that.name) &&
        Objects.equals(namingHint, that.namingHint) &&
        Objects.equals(type, that.type) &&
        Objects.equals(action, that.action) &&
        Objects.equals(policy, that.policy) &&
        Objects.equals(who, that.who) &&
        whoUnknown == that.whoUnknown &&
        whatUnknown == that.whatUnknown &&
        Objects.equals(whoStreamed, that.whoStreamed) &&
        notInternalizable == that.notInternalizable &&
        whoLocked == that.whoLocked &&
        Objects.equals(whoLockedReason, that.whoLockedReason) &&
        inheritanceLocked == that.inheritanceLocked &&
        Objects.equals(inheritanceLockedReason, that.inheritanceLockedReason) &&
        whatLocked == that.whatLocked &&
        Objects.equals(whatLockedReason, that.whatLockedReason) &&
        nameLocked == that.nameLocked &&
        Objects.equals(nameLockedReason, that.nameLockedReason) &&
        deleteLocked == that.deleteLocked &&
        Objects.equals(deleteLockedReason, that.deleteLockedReason) &&
        ownersLocked == that.ownersLocked &&
        Objects.equals(ownersLockedReason, that.ownersLockedReason) &&
        Objects.equals(actualName, that.actualName) &&
        incomplete == that.incomplete &&
        Objects.equals(tags, that.tags) &&
        Objects.equals(commonWhatDataObject, that.commonWhatDataObject) &&
        Objects.equals(scimAssignments, that.scimAssignments);
  }

  @Override
  public int hashCode() {
    return Objects.hash(externalId, name, namingHint, type, action, policy, who, whoUnknown, whatUnknown, whoStreamed, notInternalizable, whoLocked, whoLockedReason, inheritanceLocked, inheritanceLockedReason, whatLocked, whatLockedReason, nameLocked, nameLockedReason, deleteLocked, deleteLockedReason, ownersLocked, ownersLockedReason, actualName, incomplete, tags, commonWhatDataObject, scimAssignments);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String externalId;

    private String name;

    private String namingHint = "";

    private String type;

    private AccessControlAction action;

    private String policy;

    private WhoItemImport who = new WhoItemImport();

    private boolean whoUnknown = false;

    private boolean whatUnknown = false;

    /**
     * When set, all WHO items (users, access controls and data share recipients) are sent as separate upsertAccessControlWho commands followed by accessControlFinished with who set, and who is ignored.
     */
    private Boolean whoStreamed;

    private boolean notInternalizable = false;

    private boolean whoLocked = false;

    private String whoLockedReason;

    private boolean inheritanceLocked = false;

    private String inheritanceLockedReason;

    private boolean whatLocked = false;

    private String whatLockedReason;

    private boolean nameLocked = false;

    private String nameLockedReason;

    private boolean deleteLocked = false;

    private String deleteLockedReason;

    private boolean ownersLocked = false;

    private String ownersLockedReason;

    private String actualName;

    private boolean incomplete = false;

    private List<TagImport> tags;

    private String commonWhatDataObject;

    private List<ScimAssignmentInput> scimAssignments;

    public AccessControlImport build() {
      AccessControlImport result = new AccessControlImport();
      result.externalId = this.externalId;
      result.name = this.name;
      result.namingHint = this.namingHint;
      result.type = this.type;
      result.action = this.action;
      result.policy = this.policy;
      result.who = this.who;
      result.whoUnknown = this.whoUnknown;
      result.whatUnknown = this.whatUnknown;
      result.whoStreamed = this.whoStreamed;
      result.notInternalizable = this.notInternalizable;
      result.whoLocked = this.whoLocked;
      result.whoLockedReason = this.whoLockedReason;
      result.inheritanceLocked = this.inheritanceLocked;
      result.inheritanceLockedReason = this.inheritanceLockedReason;
      result.whatLocked = this.whatLocked;
      result.whatLockedReason = this.whatLockedReason;
      result.nameLocked = this.nameLocked;
      result.nameLockedReason = this.nameLockedReason;
      result.deleteLocked = this.deleteLocked;
      result.deleteLockedReason = this.deleteLockedReason;
      result.ownersLocked = this.ownersLocked;
      result.ownersLockedReason = this.ownersLockedReason;
      result.actualName = this.actualName;
      result.incomplete = this.incomplete;
      result.tags = this.tags;
      result.commonWhatDataObject = this.commonWhatDataObject;
      result.scimAssignments = this.scimAssignments;
      return result;
    }

    public Builder externalId(String externalId) {
      this.externalId = externalId;
      return this;
    }

    public Builder name(String name) {
      this.name = name;
      return this;
    }

    public Builder namingHint(String namingHint) {
      this.namingHint = namingHint;
      return this;
    }

    public Builder type(String type) {
      this.type = type;
      return this;
    }

    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    public Builder policy(String policy) {
      this.policy = policy;
      return this;
    }

    public Builder who(WhoItemImport who) {
      this.who = who;
      return this;
    }

    public Builder whoUnknown(boolean whoUnknown) {
      this.whoUnknown = whoUnknown;
      return this;
    }

    public Builder whatUnknown(boolean whatUnknown) {
      this.whatUnknown = whatUnknown;
      return this;
    }

    /**
     * When set, all WHO items (users, access controls and data share recipients) are sent as separate upsertAccessControlWho commands followed by accessControlFinished with who set, and who is ignored.
     */
    public Builder whoStreamed(Boolean whoStreamed) {
      this.whoStreamed = whoStreamed;
      return this;
    }

    public Builder notInternalizable(boolean notInternalizable) {
      this.notInternalizable = notInternalizable;
      return this;
    }

    public Builder whoLocked(boolean whoLocked) {
      this.whoLocked = whoLocked;
      return this;
    }

    public Builder whoLockedReason(String whoLockedReason) {
      this.whoLockedReason = whoLockedReason;
      return this;
    }

    public Builder inheritanceLocked(boolean inheritanceLocked) {
      this.inheritanceLocked = inheritanceLocked;
      return this;
    }

    public Builder inheritanceLockedReason(String inheritanceLockedReason) {
      this.inheritanceLockedReason = inheritanceLockedReason;
      return this;
    }

    public Builder whatLocked(boolean whatLocked) {
      this.whatLocked = whatLocked;
      return this;
    }

    public Builder whatLockedReason(String whatLockedReason) {
      this.whatLockedReason = whatLockedReason;
      return this;
    }

    public Builder nameLocked(boolean nameLocked) {
      this.nameLocked = nameLocked;
      return this;
    }

    public Builder nameLockedReason(String nameLockedReason) {
      this.nameLockedReason = nameLockedReason;
      return this;
    }

    public Builder deleteLocked(boolean deleteLocked) {
      this.deleteLocked = deleteLocked;
      return this;
    }

    public Builder deleteLockedReason(String deleteLockedReason) {
      this.deleteLockedReason = deleteLockedReason;
      return this;
    }

    public Builder ownersLocked(boolean ownersLocked) {
      this.ownersLocked = ownersLocked;
      return this;
    }

    public Builder ownersLockedReason(String ownersLockedReason) {
      this.ownersLockedReason = ownersLockedReason;
      return this;
    }

    public Builder actualName(String actualName) {
      this.actualName = actualName;
      return this;
    }

    public Builder incomplete(boolean incomplete) {
      this.incomplete = incomplete;
      return this;
    }

    public Builder tags(List<TagImport> tags) {
      this.tags = tags;
      return this;
    }

    public Builder commonWhatDataObject(String commonWhatDataObject) {
      this.commonWhatDataObject = commonWhatDataObject;
      return this;
    }

    public Builder scimAssignments(List<ScimAssignmentInput> scimAssignments) {
      this.scimAssignments = scimAssignments;
      return this;
    }
  }
}
