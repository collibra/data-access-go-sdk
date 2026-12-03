package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to create or update a grant category.
 */
@Generated
public class GrantCategoryInput {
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
   * If true, access controls of this category can be created in the UI.
   */
  private Boolean canCreate;

  /**
   * Specifies if a user can request access to grants of this category or not. This is purely a frontend check.
   */
  private Boolean canRequestAccess;

  /**
   * If true, providing a description for access controls in this category is mandatory.
   */
  private Boolean descriptionMandatory;

  /**
   * If true, it is possible to create multiple access controls with the same name in this category. Otherwise, this will be blocked.
   */
  private Boolean allowDuplicateNames;

  /**
   * If true, access controls in this category can be linked to multiple data sources. Otherwise, they will be limited to a single data source.
   */
  private Boolean multiDataSource;

  /**
   * For each data source, a default access control type can be specified.
   */
  private List<GrantCategoryTypeForDataSourceInput> defaultTypePerDataSource;

  /**
   * If true, no local exceptions for masks and filters are calculated for corresponding access controls. Regular global exceptions will be used instead.
   */
  private Boolean globalExceptions;

  /**
   * If true, a from-target import takes WHO changes made directly in the data source over into the graph, instead of the next export reverting them. Applies to named types only.
   */
  private Boolean acceptDirectSourceChanges;

  /**
   * Specifies which types can be put as WHO items for access controls in this category.
   */
  private GrantCategoryAllowedWhoItemsInput allowedWhoItems;

  /**
   * Specifies which types can be put as WHAT items for access controls in this category.
   */
  private GrantCategoryAllowedWhatItemsInput allowedWhatItems;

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

  public GrantCategoryInput() {
  }

  public GrantCategoryInput(String name, String namePlural, String description, String icon,
      Boolean canCreate, Boolean canRequestAccess, Boolean descriptionMandatory,
      Boolean allowDuplicateNames, Boolean multiDataSource,
      List<GrantCategoryTypeForDataSourceInput> defaultTypePerDataSource, Boolean globalExceptions,
      Boolean acceptDirectSourceChanges, GrantCategoryAllowedWhoItemsInput allowedWhoItems,
      GrantCategoryAllowedWhatItemsInput allowedWhatItems, String nameRegEx, String nameRegExMsg,
      String namingHintRegEx, String namingHintRegExMsg, List<AccessControlLock> locksOnCreate) {
    this.name = name;
    this.namePlural = namePlural;
    this.description = description;
    this.icon = icon;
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
   * If true, access controls of this category can be created in the UI.
   */
  public Boolean getCanCreate() {
    return canCreate;
  }

  public void setCanCreate(Boolean canCreate) {
    this.canCreate = canCreate;
  }

  /**
   * Specifies if a user can request access to grants of this category or not. This is purely a frontend check.
   */
  public Boolean getCanRequestAccess() {
    return canRequestAccess;
  }

  public void setCanRequestAccess(Boolean canRequestAccess) {
    this.canRequestAccess = canRequestAccess;
  }

  /**
   * If true, providing a description for access controls in this category is mandatory.
   */
  public Boolean getDescriptionMandatory() {
    return descriptionMandatory;
  }

  public void setDescriptionMandatory(Boolean descriptionMandatory) {
    this.descriptionMandatory = descriptionMandatory;
  }

  /**
   * If true, it is possible to create multiple access controls with the same name in this category. Otherwise, this will be blocked.
   */
  public Boolean getAllowDuplicateNames() {
    return allowDuplicateNames;
  }

  public void setAllowDuplicateNames(Boolean allowDuplicateNames) {
    this.allowDuplicateNames = allowDuplicateNames;
  }

  /**
   * If true, access controls in this category can be linked to multiple data sources. Otherwise, they will be limited to a single data source.
   */
  public Boolean getMultiDataSource() {
    return multiDataSource;
  }

  public void setMultiDataSource(Boolean multiDataSource) {
    this.multiDataSource = multiDataSource;
  }

  /**
   * For each data source, a default access control type can be specified.
   */
  public List<GrantCategoryTypeForDataSourceInput> getDefaultTypePerDataSource() {
    return defaultTypePerDataSource;
  }

  public void setDefaultTypePerDataSource(
      List<GrantCategoryTypeForDataSourceInput> defaultTypePerDataSource) {
    this.defaultTypePerDataSource = defaultTypePerDataSource;
  }

  /**
   * If true, no local exceptions for masks and filters are calculated for corresponding access controls. Regular global exceptions will be used instead.
   */
  public Boolean getGlobalExceptions() {
    return globalExceptions;
  }

  public void setGlobalExceptions(Boolean globalExceptions) {
    this.globalExceptions = globalExceptions;
  }

  /**
   * If true, a from-target import takes WHO changes made directly in the data source over into the graph, instead of the next export reverting them. Applies to named types only.
   */
  public Boolean getAcceptDirectSourceChanges() {
    return acceptDirectSourceChanges;
  }

  public void setAcceptDirectSourceChanges(Boolean acceptDirectSourceChanges) {
    this.acceptDirectSourceChanges = acceptDirectSourceChanges;
  }

  /**
   * Specifies which types can be put as WHO items for access controls in this category.
   */
  public GrantCategoryAllowedWhoItemsInput getAllowedWhoItems() {
    return allowedWhoItems;
  }

  public void setAllowedWhoItems(GrantCategoryAllowedWhoItemsInput allowedWhoItems) {
    this.allowedWhoItems = allowedWhoItems;
  }

  /**
   * Specifies which types can be put as WHAT items for access controls in this category.
   */
  public GrantCategoryAllowedWhatItemsInput getAllowedWhatItems() {
    return allowedWhatItems;
  }

  public void setAllowedWhatItems(GrantCategoryAllowedWhatItemsInput allowedWhatItems) {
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
    return "GrantCategoryInput{name='" + name + "', namePlural='" + namePlural + "', description='" + description + "', icon='" + icon + "', canCreate='" + canCreate + "', canRequestAccess='" + canRequestAccess + "', descriptionMandatory='" + descriptionMandatory + "', allowDuplicateNames='" + allowDuplicateNames + "', multiDataSource='" + multiDataSource + "', defaultTypePerDataSource='" + defaultTypePerDataSource + "', globalExceptions='" + globalExceptions + "', acceptDirectSourceChanges='" + acceptDirectSourceChanges + "', allowedWhoItems='" + allowedWhoItems + "', allowedWhatItems='" + allowedWhatItems + "', nameRegEx='" + nameRegEx + "', nameRegExMsg='" + nameRegExMsg + "', namingHintRegEx='" + namingHintRegEx + "', namingHintRegExMsg='" + namingHintRegExMsg + "', locksOnCreate='" + locksOnCreate + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GrantCategoryInput that = (GrantCategoryInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(namePlural, that.namePlural) &&
        Objects.equals(description, that.description) &&
        Objects.equals(icon, that.icon) &&
        Objects.equals(canCreate, that.canCreate) &&
        Objects.equals(canRequestAccess, that.canRequestAccess) &&
        Objects.equals(descriptionMandatory, that.descriptionMandatory) &&
        Objects.equals(allowDuplicateNames, that.allowDuplicateNames) &&
        Objects.equals(multiDataSource, that.multiDataSource) &&
        Objects.equals(defaultTypePerDataSource, that.defaultTypePerDataSource) &&
        Objects.equals(globalExceptions, that.globalExceptions) &&
        Objects.equals(acceptDirectSourceChanges, that.acceptDirectSourceChanges) &&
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
    return Objects.hash(name, namePlural, description, icon, canCreate, canRequestAccess, descriptionMandatory, allowDuplicateNames, multiDataSource, defaultTypePerDataSource, globalExceptions, acceptDirectSourceChanges, allowedWhoItems, allowedWhatItems, nameRegEx, nameRegExMsg, namingHintRegEx, namingHintRegExMsg, locksOnCreate);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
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
     * If true, access controls of this category can be created in the UI.
     */
    private Boolean canCreate;

    /**
     * Specifies if a user can request access to grants of this category or not. This is purely a frontend check.
     */
    private Boolean canRequestAccess;

    /**
     * If true, providing a description for access controls in this category is mandatory.
     */
    private Boolean descriptionMandatory;

    /**
     * If true, it is possible to create multiple access controls with the same name in this category. Otherwise, this will be blocked.
     */
    private Boolean allowDuplicateNames;

    /**
     * If true, access controls in this category can be linked to multiple data sources. Otherwise, they will be limited to a single data source.
     */
    private Boolean multiDataSource;

    /**
     * For each data source, a default access control type can be specified.
     */
    private List<GrantCategoryTypeForDataSourceInput> defaultTypePerDataSource;

    /**
     * If true, no local exceptions for masks and filters are calculated for corresponding access controls. Regular global exceptions will be used instead.
     */
    private Boolean globalExceptions;

    /**
     * If true, a from-target import takes WHO changes made directly in the data source over into the graph, instead of the next export reverting them. Applies to named types only.
     */
    private Boolean acceptDirectSourceChanges;

    /**
     * Specifies which types can be put as WHO items for access controls in this category.
     */
    private GrantCategoryAllowedWhoItemsInput allowedWhoItems;

    /**
     * Specifies which types can be put as WHAT items for access controls in this category.
     */
    private GrantCategoryAllowedWhatItemsInput allowedWhatItems;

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

    public GrantCategoryInput build() {
      GrantCategoryInput result = new GrantCategoryInput();
      result.name = this.name;
      result.namePlural = this.namePlural;
      result.description = this.description;
      result.icon = this.icon;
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
     * If true, access controls of this category can be created in the UI.
     */
    public Builder canCreate(Boolean canCreate) {
      this.canCreate = canCreate;
      return this;
    }

    /**
     * Specifies if a user can request access to grants of this category or not. This is purely a frontend check.
     */
    public Builder canRequestAccess(Boolean canRequestAccess) {
      this.canRequestAccess = canRequestAccess;
      return this;
    }

    /**
     * If true, providing a description for access controls in this category is mandatory.
     */
    public Builder descriptionMandatory(Boolean descriptionMandatory) {
      this.descriptionMandatory = descriptionMandatory;
      return this;
    }

    /**
     * If true, it is possible to create multiple access controls with the same name in this category. Otherwise, this will be blocked.
     */
    public Builder allowDuplicateNames(Boolean allowDuplicateNames) {
      this.allowDuplicateNames = allowDuplicateNames;
      return this;
    }

    /**
     * If true, access controls in this category can be linked to multiple data sources. Otherwise, they will be limited to a single data source.
     */
    public Builder multiDataSource(Boolean multiDataSource) {
      this.multiDataSource = multiDataSource;
      return this;
    }

    /**
     * For each data source, a default access control type can be specified.
     */
    public Builder defaultTypePerDataSource(
        List<GrantCategoryTypeForDataSourceInput> defaultTypePerDataSource) {
      this.defaultTypePerDataSource = defaultTypePerDataSource;
      return this;
    }

    /**
     * If true, no local exceptions for masks and filters are calculated for corresponding access controls. Regular global exceptions will be used instead.
     */
    public Builder globalExceptions(Boolean globalExceptions) {
      this.globalExceptions = globalExceptions;
      return this;
    }

    /**
     * If true, a from-target import takes WHO changes made directly in the data source over into the graph, instead of the next export reverting them. Applies to named types only.
     */
    public Builder acceptDirectSourceChanges(Boolean acceptDirectSourceChanges) {
      this.acceptDirectSourceChanges = acceptDirectSourceChanges;
      return this;
    }

    /**
     * Specifies which types can be put as WHO items for access controls in this category.
     */
    public Builder allowedWhoItems(GrantCategoryAllowedWhoItemsInput allowedWhoItems) {
      this.allowedWhoItems = allowedWhoItems;
      return this;
    }

    /**
     * Specifies which types can be put as WHAT items for access controls in this category.
     */
    public Builder allowedWhatItems(GrantCategoryAllowedWhatItemsInput allowedWhatItems) {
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
