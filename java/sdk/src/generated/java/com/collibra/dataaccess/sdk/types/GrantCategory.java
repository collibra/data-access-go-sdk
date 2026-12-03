package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * Represent a grant category. Grant categories are used to categorize access controls with `action=Grant` to allow structuring them better.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class GrantCategory implements GrantCategoryResult {
  /**
   * A unique identifier for the grant category.
   */
  private String id;

  /**
   * The time at which the grant category was created.
   */
  private Instant createdAt;

  /**
   * The time at which the grant category was last modified.
   */
  private Instant modifiedAt;

  /**
   * If true, this grant category is provisioned by the system and cannot be edited or removed.
   */
  private boolean isSystem;

  /**
   * Display name for the grant category.
   */
  private String name;

  /**
   * The plural form of the display name for the grant category.
   */
  private String namePlural;

  /**
   * Description of the grant category.
   */
  private String description;

  /**
   * The icon to use in the user interface to identify grants of this category.
   */
  private String icon;

  /**
   * If true, new access controls will be created in this category as default and imported (external) access controls will also be in this category.
   */
  private boolean isDefault;

  /**
   * If true, access controls of this category can be created in the UI.
   */
  private boolean canCreate;

  /**
   * Specifies if a user can request access to grants of this category or not. This is purely a frontend check.
   */
  private boolean canRequestAccess;

  /**
   * If true, providing a description for access controls in this category is mandatory.
   */
  private boolean descriptionMandatory;

  /**
   * If true, it is possible to create multiple access controls with the same name in this category. Otherwise, this will be blocked.
   */
  private boolean allowDuplicateNames;

  /**
   * If true, access controls in this category can be linked to multiple data sources. Otherwise, they will be limited to a single data source.
   */
  private boolean multiDataSource;

  /**
   * For each data source, a default access control type can be specified.
   */
  private List<GrantCategoryTypeForDataSource> defaultTypePerDataSource;

  /**
   * If true, no local exceptions for masks and filters are calculated for corresponding access controls. Regular global exceptions will be used instead.
   */
  private boolean globalExceptions;

  /**
   * If true, a from-target import takes WHO changes made directly in the data source over into the graph, instead of the next export reverting them. Applies to named types only.
   */
  private boolean acceptDirectSourceChanges;

  /**
   * Specifies which types can be put as WHO items for access controls in this category.
   */
  private GrantCategoryAllowedWhoItems allowedWhoItems;

  /**
   * Specifies which types can be put as WHAT items for access controls in this category.
   */
  private GrantCategoryAllowedWhatItems allowedWhatItems;

  /**
   * If specified, the name of access controls in this category need to comply with the given regular expression.
   */
  private String nameRegEx;

  /**
   * The message shown to the user when the name does not comply with the regular expression.
   */
  private String nameRegExMsg;

  /**
   * If specified, the naming hint of access controls in this category need to comply with the given regular expression.
   */
  private String namingHintRegEx;

  /**
   * The message shown to the user when the name does not comply with the regular expression.
   */
  private String namingHintRegExMsg;

  /**
   * The locks that need to be set when an access control in this category is created.
   */
  private List<AccessControlLock> locksOnCreate;

  public GrantCategory() {
  }

  public GrantCategory(String id, Instant createdAt, Instant modifiedAt, boolean isSystem,
      String name, String namePlural, String description, String icon, boolean isDefault,
      boolean canCreate, boolean canRequestAccess, boolean descriptionMandatory,
      boolean allowDuplicateNames, boolean multiDataSource,
      List<GrantCategoryTypeForDataSource> defaultTypePerDataSource, boolean globalExceptions,
      boolean acceptDirectSourceChanges, GrantCategoryAllowedWhoItems allowedWhoItems,
      GrantCategoryAllowedWhatItems allowedWhatItems, String nameRegEx, String nameRegExMsg,
      String namingHintRegEx, String namingHintRegExMsg, List<AccessControlLock> locksOnCreate) {
    this.id = id;
    this.createdAt = createdAt;
    this.modifiedAt = modifiedAt;
    this.isSystem = isSystem;
    this.name = name;
    this.namePlural = namePlural;
    this.description = description;
    this.icon = icon;
    this.isDefault = isDefault;
    this.canCreate = canCreate;
    this.canRequestAccess = canRequestAccess;
    this.descriptionMandatory = descriptionMandatory;
    this.allowDuplicateNames = allowDuplicateNames;
    this.multiDataSource = multiDataSource;
    this.defaultTypePerDataSource = defaultTypePerDataSource;
    this.globalExceptions = globalExceptions;
    this.acceptDirectSourceChanges = acceptDirectSourceChanges;
    this.allowedWhoItems = allowedWhoItems;
    this.allowedWhatItems = allowedWhatItems;
    this.nameRegEx = nameRegEx;
    this.nameRegExMsg = nameRegExMsg;
    this.namingHintRegEx = namingHintRegEx;
    this.namingHintRegExMsg = namingHintRegExMsg;
    this.locksOnCreate = locksOnCreate;
  }

  /**
   * A unique identifier for the grant category.
   */
  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  /**
   * The time at which the grant category was created.
   */
  public Instant getCreatedAt() {
    return createdAt;
  }

  public void setCreatedAt(Instant createdAt) {
    this.createdAt = createdAt;
  }

  /**
   * The time at which the grant category was last modified.
   */
  public Instant getModifiedAt() {
    return modifiedAt;
  }

  public void setModifiedAt(Instant modifiedAt) {
    this.modifiedAt = modifiedAt;
  }

  /**
   * If true, this grant category is provisioned by the system and cannot be edited or removed.
   */
  public boolean getIsSystem() {
    return isSystem;
  }

  public void setIsSystem(boolean isSystem) {
    this.isSystem = isSystem;
  }

  /**
   * Display name for the grant category.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The plural form of the display name for the grant category.
   */
  public String getNamePlural() {
    return namePlural;
  }

  public void setNamePlural(String namePlural) {
    this.namePlural = namePlural;
  }

  /**
   * Description of the grant category.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * The icon to use in the user interface to identify grants of this category.
   */
  public String getIcon() {
    return icon;
  }

  public void setIcon(String icon) {
    this.icon = icon;
  }

  /**
   * If true, new access controls will be created in this category as default and imported (external) access controls will also be in this category.
   */
  public boolean getIsDefault() {
    return isDefault;
  }

  public void setIsDefault(boolean isDefault) {
    this.isDefault = isDefault;
  }

  /**
   * If true, access controls of this category can be created in the UI.
   */
  public boolean getCanCreate() {
    return canCreate;
  }

  public void setCanCreate(boolean canCreate) {
    this.canCreate = canCreate;
  }

  /**
   * Specifies if a user can request access to grants of this category or not. This is purely a frontend check.
   */
  public boolean getCanRequestAccess() {
    return canRequestAccess;
  }

  public void setCanRequestAccess(boolean canRequestAccess) {
    this.canRequestAccess = canRequestAccess;
  }

  /**
   * If true, providing a description for access controls in this category is mandatory.
   */
  public boolean getDescriptionMandatory() {
    return descriptionMandatory;
  }

  public void setDescriptionMandatory(boolean descriptionMandatory) {
    this.descriptionMandatory = descriptionMandatory;
  }

  /**
   * If true, it is possible to create multiple access controls with the same name in this category. Otherwise, this will be blocked.
   */
  public boolean getAllowDuplicateNames() {
    return allowDuplicateNames;
  }

  public void setAllowDuplicateNames(boolean allowDuplicateNames) {
    this.allowDuplicateNames = allowDuplicateNames;
  }

  /**
   * If true, access controls in this category can be linked to multiple data sources. Otherwise, they will be limited to a single data source.
   */
  public boolean getMultiDataSource() {
    return multiDataSource;
  }

  public void setMultiDataSource(boolean multiDataSource) {
    this.multiDataSource = multiDataSource;
  }

  /**
   * For each data source, a default access control type can be specified.
   */
  public List<GrantCategoryTypeForDataSource> getDefaultTypePerDataSource() {
    return defaultTypePerDataSource;
  }

  public void setDefaultTypePerDataSource(
      List<GrantCategoryTypeForDataSource> defaultTypePerDataSource) {
    this.defaultTypePerDataSource = defaultTypePerDataSource;
  }

  /**
   * If true, no local exceptions for masks and filters are calculated for corresponding access controls. Regular global exceptions will be used instead.
   */
  public boolean getGlobalExceptions() {
    return globalExceptions;
  }

  public void setGlobalExceptions(boolean globalExceptions) {
    this.globalExceptions = globalExceptions;
  }

  /**
   * If true, a from-target import takes WHO changes made directly in the data source over into the graph, instead of the next export reverting them. Applies to named types only.
   */
  public boolean getAcceptDirectSourceChanges() {
    return acceptDirectSourceChanges;
  }

  public void setAcceptDirectSourceChanges(boolean acceptDirectSourceChanges) {
    this.acceptDirectSourceChanges = acceptDirectSourceChanges;
  }

  /**
   * Specifies which types can be put as WHO items for access controls in this category.
   */
  public GrantCategoryAllowedWhoItems getAllowedWhoItems() {
    return allowedWhoItems;
  }

  public void setAllowedWhoItems(GrantCategoryAllowedWhoItems allowedWhoItems) {
    this.allowedWhoItems = allowedWhoItems;
  }

  /**
   * Specifies which types can be put as WHAT items for access controls in this category.
   */
  public GrantCategoryAllowedWhatItems getAllowedWhatItems() {
    return allowedWhatItems;
  }

  public void setAllowedWhatItems(GrantCategoryAllowedWhatItems allowedWhatItems) {
    this.allowedWhatItems = allowedWhatItems;
  }

  /**
   * If specified, the name of access controls in this category need to comply with the given regular expression.
   */
  public String getNameRegEx() {
    return nameRegEx;
  }

  public void setNameRegEx(String nameRegEx) {
    this.nameRegEx = nameRegEx;
  }

  /**
   * The message shown to the user when the name does not comply with the regular expression.
   */
  public String getNameRegExMsg() {
    return nameRegExMsg;
  }

  public void setNameRegExMsg(String nameRegExMsg) {
    this.nameRegExMsg = nameRegExMsg;
  }

  /**
   * If specified, the naming hint of access controls in this category need to comply with the given regular expression.
   */
  public String getNamingHintRegEx() {
    return namingHintRegEx;
  }

  public void setNamingHintRegEx(String namingHintRegEx) {
    this.namingHintRegEx = namingHintRegEx;
  }

  /**
   * The message shown to the user when the name does not comply with the regular expression.
   */
  public String getNamingHintRegExMsg() {
    return namingHintRegExMsg;
  }

  public void setNamingHintRegExMsg(String namingHintRegExMsg) {
    this.namingHintRegExMsg = namingHintRegExMsg;
  }

  /**
   * The locks that need to be set when an access control in this category is created.
   */
  public List<AccessControlLock> getLocksOnCreate() {
    return locksOnCreate;
  }

  public void setLocksOnCreate(List<AccessControlLock> locksOnCreate) {
    this.locksOnCreate = locksOnCreate;
  }

  @Override
  public String toString() {
    return "GrantCategory{id='" + id + "', createdAt='" + createdAt + "', modifiedAt='" + modifiedAt + "', isSystem='" + isSystem + "', name='" + name + "', namePlural='" + namePlural + "', description='" + description + "', icon='" + icon + "', isDefault='" + isDefault + "', canCreate='" + canCreate + "', canRequestAccess='" + canRequestAccess + "', descriptionMandatory='" + descriptionMandatory + "', allowDuplicateNames='" + allowDuplicateNames + "', multiDataSource='" + multiDataSource + "', defaultTypePerDataSource='" + defaultTypePerDataSource + "', globalExceptions='" + globalExceptions + "', acceptDirectSourceChanges='" + acceptDirectSourceChanges + "', allowedWhoItems='" + allowedWhoItems + "', allowedWhatItems='" + allowedWhatItems + "', nameRegEx='" + nameRegEx + "', nameRegExMsg='" + nameRegExMsg + "', namingHintRegEx='" + namingHintRegEx + "', namingHintRegExMsg='" + namingHintRegExMsg + "', locksOnCreate='" + locksOnCreate + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GrantCategory that = (GrantCategory) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(createdAt, that.createdAt) &&
        Objects.equals(modifiedAt, that.modifiedAt) &&
        isSystem == that.isSystem &&
        Objects.equals(name, that.name) &&
        Objects.equals(namePlural, that.namePlural) &&
        Objects.equals(description, that.description) &&
        Objects.equals(icon, that.icon) &&
        isDefault == that.isDefault &&
        canCreate == that.canCreate &&
        canRequestAccess == that.canRequestAccess &&
        descriptionMandatory == that.descriptionMandatory &&
        allowDuplicateNames == that.allowDuplicateNames &&
        multiDataSource == that.multiDataSource &&
        Objects.equals(defaultTypePerDataSource, that.defaultTypePerDataSource) &&
        globalExceptions == that.globalExceptions &&
        acceptDirectSourceChanges == that.acceptDirectSourceChanges &&
        Objects.equals(allowedWhoItems, that.allowedWhoItems) &&
        Objects.equals(allowedWhatItems, that.allowedWhatItems) &&
        Objects.equals(nameRegEx, that.nameRegEx) &&
        Objects.equals(nameRegExMsg, that.nameRegExMsg) &&
        Objects.equals(namingHintRegEx, that.namingHintRegEx) &&
        Objects.equals(namingHintRegExMsg, that.namingHintRegExMsg) &&
        Objects.equals(locksOnCreate, that.locksOnCreate);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, createdAt, modifiedAt, isSystem, name, namePlural, description, icon, isDefault, canCreate, canRequestAccess, descriptionMandatory, allowDuplicateNames, multiDataSource, defaultTypePerDataSource, globalExceptions, acceptDirectSourceChanges, allowedWhoItems, allowedWhatItems, nameRegEx, nameRegExMsg, namingHintRegEx, namingHintRegExMsg, locksOnCreate);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * A unique identifier for the grant category.
     */
    private String id;

    /**
     * The time at which the grant category was created.
     */
    private Instant createdAt;

    /**
     * The time at which the grant category was last modified.
     */
    private Instant modifiedAt;

    /**
     * If true, this grant category is provisioned by the system and cannot be edited or removed.
     */
    private boolean isSystem;

    /**
     * Display name for the grant category.
     */
    private String name;

    /**
     * The plural form of the display name for the grant category.
     */
    private String namePlural;

    /**
     * Description of the grant category.
     */
    private String description;

    /**
     * The icon to use in the user interface to identify grants of this category.
     */
    private String icon;

    /**
     * If true, new access controls will be created in this category as default and imported (external) access controls will also be in this category.
     */
    private boolean isDefault;

    /**
     * If true, access controls of this category can be created in the UI.
     */
    private boolean canCreate;

    /**
     * Specifies if a user can request access to grants of this category or not. This is purely a frontend check.
     */
    private boolean canRequestAccess;

    /**
     * If true, providing a description for access controls in this category is mandatory.
     */
    private boolean descriptionMandatory;

    /**
     * If true, it is possible to create multiple access controls with the same name in this category. Otherwise, this will be blocked.
     */
    private boolean allowDuplicateNames;

    /**
     * If true, access controls in this category can be linked to multiple data sources. Otherwise, they will be limited to a single data source.
     */
    private boolean multiDataSource;

    /**
     * For each data source, a default access control type can be specified.
     */
    private List<GrantCategoryTypeForDataSource> defaultTypePerDataSource;

    /**
     * If true, no local exceptions for masks and filters are calculated for corresponding access controls. Regular global exceptions will be used instead.
     */
    private boolean globalExceptions;

    /**
     * If true, a from-target import takes WHO changes made directly in the data source over into the graph, instead of the next export reverting them. Applies to named types only.
     */
    private boolean acceptDirectSourceChanges;

    /**
     * Specifies which types can be put as WHO items for access controls in this category.
     */
    private GrantCategoryAllowedWhoItems allowedWhoItems;

    /**
     * Specifies which types can be put as WHAT items for access controls in this category.
     */
    private GrantCategoryAllowedWhatItems allowedWhatItems;

    /**
     * If specified, the name of access controls in this category need to comply with the given regular expression.
     */
    private String nameRegEx;

    /**
     * The message shown to the user when the name does not comply with the regular expression.
     */
    private String nameRegExMsg;

    /**
     * If specified, the naming hint of access controls in this category need to comply with the given regular expression.
     */
    private String namingHintRegEx;

    /**
     * The message shown to the user when the name does not comply with the regular expression.
     */
    private String namingHintRegExMsg;

    /**
     * The locks that need to be set when an access control in this category is created.
     */
    private List<AccessControlLock> locksOnCreate;

    public GrantCategory build() {
      GrantCategory result = new GrantCategory();
      result.id = this.id;
      result.createdAt = this.createdAt;
      result.modifiedAt = this.modifiedAt;
      result.isSystem = this.isSystem;
      result.name = this.name;
      result.namePlural = this.namePlural;
      result.description = this.description;
      result.icon = this.icon;
      result.isDefault = this.isDefault;
      result.canCreate = this.canCreate;
      result.canRequestAccess = this.canRequestAccess;
      result.descriptionMandatory = this.descriptionMandatory;
      result.allowDuplicateNames = this.allowDuplicateNames;
      result.multiDataSource = this.multiDataSource;
      result.defaultTypePerDataSource = this.defaultTypePerDataSource;
      result.globalExceptions = this.globalExceptions;
      result.acceptDirectSourceChanges = this.acceptDirectSourceChanges;
      result.allowedWhoItems = this.allowedWhoItems;
      result.allowedWhatItems = this.allowedWhatItems;
      result.nameRegEx = this.nameRegEx;
      result.nameRegExMsg = this.nameRegExMsg;
      result.namingHintRegEx = this.namingHintRegEx;
      result.namingHintRegExMsg = this.namingHintRegExMsg;
      result.locksOnCreate = this.locksOnCreate;
      return result;
    }

    /**
     * A unique identifier for the grant category.
     */
    public Builder id(String id) {
      this.id = id;
      return this;
    }

    /**
     * The time at which the grant category was created.
     */
    public Builder createdAt(Instant createdAt) {
      this.createdAt = createdAt;
      return this;
    }

    /**
     * The time at which the grant category was last modified.
     */
    public Builder modifiedAt(Instant modifiedAt) {
      this.modifiedAt = modifiedAt;
      return this;
    }

    /**
     * If true, this grant category is provisioned by the system and cannot be edited or removed.
     */
    public Builder isSystem(boolean isSystem) {
      this.isSystem = isSystem;
      return this;
    }

    /**
     * Display name for the grant category.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The plural form of the display name for the grant category.
     */
    public Builder namePlural(String namePlural) {
      this.namePlural = namePlural;
      return this;
    }

    /**
     * Description of the grant category.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * The icon to use in the user interface to identify grants of this category.
     */
    public Builder icon(String icon) {
      this.icon = icon;
      return this;
    }

    /**
     * If true, new access controls will be created in this category as default and imported (external) access controls will also be in this category.
     */
    public Builder isDefault(boolean isDefault) {
      this.isDefault = isDefault;
      return this;
    }

    /**
     * If true, access controls of this category can be created in the UI.
     */
    public Builder canCreate(boolean canCreate) {
      this.canCreate = canCreate;
      return this;
    }

    /**
     * Specifies if a user can request access to grants of this category or not. This is purely a frontend check.
     */
    public Builder canRequestAccess(boolean canRequestAccess) {
      this.canRequestAccess = canRequestAccess;
      return this;
    }

    /**
     * If true, providing a description for access controls in this category is mandatory.
     */
    public Builder descriptionMandatory(boolean descriptionMandatory) {
      this.descriptionMandatory = descriptionMandatory;
      return this;
    }

    /**
     * If true, it is possible to create multiple access controls with the same name in this category. Otherwise, this will be blocked.
     */
    public Builder allowDuplicateNames(boolean allowDuplicateNames) {
      this.allowDuplicateNames = allowDuplicateNames;
      return this;
    }

    /**
     * If true, access controls in this category can be linked to multiple data sources. Otherwise, they will be limited to a single data source.
     */
    public Builder multiDataSource(boolean multiDataSource) {
      this.multiDataSource = multiDataSource;
      return this;
    }

    /**
     * For each data source, a default access control type can be specified.
     */
    public Builder defaultTypePerDataSource(
        List<GrantCategoryTypeForDataSource> defaultTypePerDataSource) {
      this.defaultTypePerDataSource = defaultTypePerDataSource;
      return this;
    }

    /**
     * If true, no local exceptions for masks and filters are calculated for corresponding access controls. Regular global exceptions will be used instead.
     */
    public Builder globalExceptions(boolean globalExceptions) {
      this.globalExceptions = globalExceptions;
      return this;
    }

    /**
     * If true, a from-target import takes WHO changes made directly in the data source over into the graph, instead of the next export reverting them. Applies to named types only.
     */
    public Builder acceptDirectSourceChanges(boolean acceptDirectSourceChanges) {
      this.acceptDirectSourceChanges = acceptDirectSourceChanges;
      return this;
    }

    /**
     * Specifies which types can be put as WHO items for access controls in this category.
     */
    public Builder allowedWhoItems(GrantCategoryAllowedWhoItems allowedWhoItems) {
      this.allowedWhoItems = allowedWhoItems;
      return this;
    }

    /**
     * Specifies which types can be put as WHAT items for access controls in this category.
     */
    public Builder allowedWhatItems(GrantCategoryAllowedWhatItems allowedWhatItems) {
      this.allowedWhatItems = allowedWhatItems;
      return this;
    }

    /**
     * If specified, the name of access controls in this category need to comply with the given regular expression.
     */
    public Builder nameRegEx(String nameRegEx) {
      this.nameRegEx = nameRegEx;
      return this;
    }

    /**
     * The message shown to the user when the name does not comply with the regular expression.
     */
    public Builder nameRegExMsg(String nameRegExMsg) {
      this.nameRegExMsg = nameRegExMsg;
      return this;
    }

    /**
     * If specified, the naming hint of access controls in this category need to comply with the given regular expression.
     */
    public Builder namingHintRegEx(String namingHintRegEx) {
      this.namingHintRegEx = namingHintRegEx;
      return this;
    }

    /**
     * The message shown to the user when the name does not comply with the regular expression.
     */
    public Builder namingHintRegExMsg(String namingHintRegExMsg) {
      this.namingHintRegExMsg = namingHintRegExMsg;
      return this;
    }

    /**
     * The locks that need to be set when an access control in this category is created.
     */
    public Builder locksOnCreate(List<AccessControlLock> locksOnCreate) {
      this.locksOnCreate = locksOnCreate;
      return this;
    }
  }
}
