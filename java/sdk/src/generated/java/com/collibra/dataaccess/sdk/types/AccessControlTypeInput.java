package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class AccessControlTypeInput {
  /**
   * Boolean to specify that this is the default access control type to create for the data source
   */
  private Boolean isDefault;

  /**
   * The (internal) name of the type
   */
  private String type;

  /**
   * A human readable name for the access control
   */
  private String label;

  /**
   * A description of the access control type
   */
  private String description;

  /**
   * the name or base64 encoded version of the icon to use for this access control
   */
  private String icon;

  /**
   * Boolean to indicate if access controls of this type exist in the data source as objects with a name and members (like a role or a policy), so other access controls can refer to them.
   * False means they are sets of nameless bindings (an ACL system): they cannot be referred to and overlap other access controls on the same data object.
   * Collibra Data Access derives all ACL-specific behaviour from this flag, never from the type name.
   */
  private Boolean isNamedEntity;

  /**
   * Boolean to indicate whether the access control can be created from the web application or not
   */
  private Boolean canBeCreated;

  /**
   * Boolean to indicate that this (named entity) is something the user has to ‘assume’ to get these permissions. Typically, a role.
   */
  private Boolean canBeAssumed;

  /**
   * Boolean to indicate that the user can assume multiple (roles).
   */
  private Boolean canAssumeMultiple;

  /**
   * List of access control types that could be in the who list of this access control type
   * Nil indicates that all access control types are allowed. Otherwise only defined access control types are allowed to be part of the who list of this access control type.
   */
  private List<String> allowedWhoAccessControlTypes;

  /**
   * If set, this access control lives in a subset of the data source.
   * This can be used to define database roles, application roles, etc.
   */
  private String commonParentType;

  public AccessControlTypeInput() {
  }

  public AccessControlTypeInput(Boolean isDefault, String type, String label, String description,
      String icon, Boolean isNamedEntity, Boolean canBeCreated, Boolean canBeAssumed,
      Boolean canAssumeMultiple, List<String> allowedWhoAccessControlTypes,
      String commonParentType) {
    this.isDefault = isDefault;
    this.type = type;
    this.label = label;
    this.description = description;
    this.icon = icon;
    this.isNamedEntity = isNamedEntity;
    this.canBeCreated = canBeCreated;
    this.canBeAssumed = canBeAssumed;
    this.canAssumeMultiple = canAssumeMultiple;
    this.allowedWhoAccessControlTypes = allowedWhoAccessControlTypes;
    this.commonParentType = commonParentType;
  }

  /**
   * Boolean to specify that this is the default access control type to create for the data source
   */
  public Boolean getIsDefault() {
    return isDefault;
  }

  public void setIsDefault(Boolean isDefault) {
    this.isDefault = isDefault;
  }

  /**
   * The (internal) name of the type
   */
  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  /**
   * A human readable name for the access control
   */
  public String getLabel() {
    return label;
  }

  public void setLabel(String label) {
    this.label = label;
  }

  /**
   * A description of the access control type
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * the name or base64 encoded version of the icon to use for this access control
   */
  public String getIcon() {
    return icon;
  }

  public void setIcon(String icon) {
    this.icon = icon;
  }

  /**
   * Boolean to indicate if access controls of this type exist in the data source as objects with a name and members (like a role or a policy), so other access controls can refer to them.
   * False means they are sets of nameless bindings (an ACL system): they cannot be referred to and overlap other access controls on the same data object.
   * Collibra Data Access derives all ACL-specific behaviour from this flag, never from the type name.
   */
  public Boolean getIsNamedEntity() {
    return isNamedEntity;
  }

  public void setIsNamedEntity(Boolean isNamedEntity) {
    this.isNamedEntity = isNamedEntity;
  }

  /**
   * Boolean to indicate whether the access control can be created from the web application or not
   */
  public Boolean getCanBeCreated() {
    return canBeCreated;
  }

  public void setCanBeCreated(Boolean canBeCreated) {
    this.canBeCreated = canBeCreated;
  }

  /**
   * Boolean to indicate that this (named entity) is something the user has to ‘assume’ to get these permissions. Typically, a role.
   */
  public Boolean getCanBeAssumed() {
    return canBeAssumed;
  }

  public void setCanBeAssumed(Boolean canBeAssumed) {
    this.canBeAssumed = canBeAssumed;
  }

  /**
   * Boolean to indicate that the user can assume multiple (roles).
   */
  public Boolean getCanAssumeMultiple() {
    return canAssumeMultiple;
  }

  public void setCanAssumeMultiple(Boolean canAssumeMultiple) {
    this.canAssumeMultiple = canAssumeMultiple;
  }

  /**
   * List of access control types that could be in the who list of this access control type
   * Nil indicates that all access control types are allowed. Otherwise only defined access control types are allowed to be part of the who list of this access control type.
   */
  public List<String> getAllowedWhoAccessControlTypes() {
    return allowedWhoAccessControlTypes;
  }

  public void setAllowedWhoAccessControlTypes(List<String> allowedWhoAccessControlTypes) {
    this.allowedWhoAccessControlTypes = allowedWhoAccessControlTypes;
  }

  /**
   * If set, this access control lives in a subset of the data source.
   * This can be used to define database roles, application roles, etc.
   */
  public String getCommonParentType() {
    return commonParentType;
  }

  public void setCommonParentType(String commonParentType) {
    this.commonParentType = commonParentType;
  }

  @Override
  public String toString() {
    return "AccessControlTypeInput{isDefault='" + isDefault + "', type='" + type + "', label='" + label + "', description='" + description + "', icon='" + icon + "', isNamedEntity='" + isNamedEntity + "', canBeCreated='" + canBeCreated + "', canBeAssumed='" + canBeAssumed + "', canAssumeMultiple='" + canAssumeMultiple + "', allowedWhoAccessControlTypes='" + allowedWhoAccessControlTypes + "', commonParentType='" + commonParentType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlTypeInput that = (AccessControlTypeInput) o;
    return Objects.equals(isDefault, that.isDefault) &&
        Objects.equals(type, that.type) &&
        Objects.equals(label, that.label) &&
        Objects.equals(description, that.description) &&
        Objects.equals(icon, that.icon) &&
        Objects.equals(isNamedEntity, that.isNamedEntity) &&
        Objects.equals(canBeCreated, that.canBeCreated) &&
        Objects.equals(canBeAssumed, that.canBeAssumed) &&
        Objects.equals(canAssumeMultiple, that.canAssumeMultiple) &&
        Objects.equals(allowedWhoAccessControlTypes, that.allowedWhoAccessControlTypes) &&
        Objects.equals(commonParentType, that.commonParentType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(isDefault, type, label, description, icon, isNamedEntity, canBeCreated, canBeAssumed, canAssumeMultiple, allowedWhoAccessControlTypes, commonParentType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Boolean to specify that this is the default access control type to create for the data source
     */
    private Boolean isDefault;

    /**
     * The (internal) name of the type
     */
    private String type;

    /**
     * A human readable name for the access control
     */
    private String label;

    /**
     * A description of the access control type
     */
    private String description;

    /**
     * the name or base64 encoded version of the icon to use for this access control
     */
    private String icon;

    /**
     * Boolean to indicate if access controls of this type exist in the data source as objects with a name and members (like a role or a policy), so other access controls can refer to them.
     * False means they are sets of nameless bindings (an ACL system): they cannot be referred to and overlap other access controls on the same data object.
     * Collibra Data Access derives all ACL-specific behaviour from this flag, never from the type name.
     */
    private Boolean isNamedEntity;

    /**
     * Boolean to indicate whether the access control can be created from the web application or not
     */
    private Boolean canBeCreated;

    /**
     * Boolean to indicate that this (named entity) is something the user has to ‘assume’ to get these permissions. Typically, a role.
     */
    private Boolean canBeAssumed;

    /**
     * Boolean to indicate that the user can assume multiple (roles).
     */
    private Boolean canAssumeMultiple;

    /**
     * List of access control types that could be in the who list of this access control type
     * Nil indicates that all access control types are allowed. Otherwise only defined access control types are allowed to be part of the who list of this access control type.
     */
    private List<String> allowedWhoAccessControlTypes;

    /**
     * If set, this access control lives in a subset of the data source.
     * This can be used to define database roles, application roles, etc.
     */
    private String commonParentType;

    public AccessControlTypeInput build() {
      AccessControlTypeInput result = new AccessControlTypeInput();
      result.isDefault = this.isDefault;
      result.type = this.type;
      result.label = this.label;
      result.description = this.description;
      result.icon = this.icon;
      result.isNamedEntity = this.isNamedEntity;
      result.canBeCreated = this.canBeCreated;
      result.canBeAssumed = this.canBeAssumed;
      result.canAssumeMultiple = this.canAssumeMultiple;
      result.allowedWhoAccessControlTypes = this.allowedWhoAccessControlTypes;
      result.commonParentType = this.commonParentType;
      return result;
    }

    /**
     * Boolean to specify that this is the default access control type to create for the data source
     */
    public Builder isDefault(Boolean isDefault) {
      this.isDefault = isDefault;
      return this;
    }

    /**
     * The (internal) name of the type
     */
    public Builder type(String type) {
      this.type = type;
      return this;
    }

    /**
     * A human readable name for the access control
     */
    public Builder label(String label) {
      this.label = label;
      return this;
    }

    /**
     * A description of the access control type
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * the name or base64 encoded version of the icon to use for this access control
     */
    public Builder icon(String icon) {
      this.icon = icon;
      return this;
    }

    /**
     * Boolean to indicate if access controls of this type exist in the data source as objects with a name and members (like a role or a policy), so other access controls can refer to them.
     * False means they are sets of nameless bindings (an ACL system): they cannot be referred to and overlap other access controls on the same data object.
     * Collibra Data Access derives all ACL-specific behaviour from this flag, never from the type name.
     */
    public Builder isNamedEntity(Boolean isNamedEntity) {
      this.isNamedEntity = isNamedEntity;
      return this;
    }

    /**
     * Boolean to indicate whether the access control can be created from the web application or not
     */
    public Builder canBeCreated(Boolean canBeCreated) {
      this.canBeCreated = canBeCreated;
      return this;
    }

    /**
     * Boolean to indicate that this (named entity) is something the user has to ‘assume’ to get these permissions. Typically, a role.
     */
    public Builder canBeAssumed(Boolean canBeAssumed) {
      this.canBeAssumed = canBeAssumed;
      return this;
    }

    /**
     * Boolean to indicate that the user can assume multiple (roles).
     */
    public Builder canAssumeMultiple(Boolean canAssumeMultiple) {
      this.canAssumeMultiple = canAssumeMultiple;
      return this;
    }

    /**
     * List of access control types that could be in the who list of this access control type
     * Nil indicates that all access control types are allowed. Otherwise only defined access control types are allowed to be part of the who list of this access control type.
     */
    public Builder allowedWhoAccessControlTypes(List<String> allowedWhoAccessControlTypes) {
      this.allowedWhoAccessControlTypes = allowedWhoAccessControlTypes;
      return this;
    }

    /**
     * If set, this access control lives in a subset of the data source.
     * This can be used to define database roles, application roles, etc.
     */
    public Builder commonParentType(String commonParentType) {
      this.commonParentType = commonParentType;
      return this;
    }
  }
}
