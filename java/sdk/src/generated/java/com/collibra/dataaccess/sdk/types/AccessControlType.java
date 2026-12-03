package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * A single access control type.
 */
@Generated
public class AccessControlType {
  /**
   * If true, this is the default access control type (when creating a new access control).
   */
  private Boolean isDefault;

  /**
   * The internal identifier for the access control type.
   */
  private String type;

  /**
   * The display label for the access control type.
   */
  private String label;

  /**
   * The description of the access control type.
   */
  private String description;

  private String icon;

  /**
   * If true, access controls of this type exist in the data source as objects with a name and members (like a role), so other access controls can refer to them. If false, they are sets of nameless bindings (an ACL system) that cannot be referred to and overlap other access controls on the same data object.
   */
  private Boolean isNamedEntity;

  /**
   * If true, access controls can we created with this type.
   */
  private Boolean canBeCreated;

  /**
   * If true, access controls of this type can be assumed by a user in the data source (e.g. an Account Role in Snowflake).
   */
  private Boolean canBeAssumed;

  /**
   * If true, multiple access controls of this type can be assumed by a user in the data source (e.g. an Account Role in Snowflake).
   */
  private Boolean canAssumeMultiple;

  /**
   * Used to limit the types of WHO links that can be set on this access control.
   */
  private List<String> allowedWhoAccessControlTypes;

  /**
   * Optional data object type which needs to be the common parent for all data objects in the WHAT list (e.g. a Database Role in Snowflake requires all WHAT items to be from the same database).
   */
  private String commonParentType;

  public AccessControlType() {
  }

  public AccessControlType(Boolean isDefault, String type, String label, String description,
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
   * If true, this is the default access control type (when creating a new access control).
   */
  public Boolean getIsDefault() {
    return isDefault;
  }

  public void setIsDefault(Boolean isDefault) {
    this.isDefault = isDefault;
  }

  /**
   * The internal identifier for the access control type.
   */
  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  /**
   * The display label for the access control type.
   */
  public String getLabel() {
    return label;
  }

  public void setLabel(String label) {
    this.label = label;
  }

  /**
   * The description of the access control type.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public String getIcon() {
    return icon;
  }

  public void setIcon(String icon) {
    this.icon = icon;
  }

  /**
   * If true, access controls of this type exist in the data source as objects with a name and members (like a role), so other access controls can refer to them. If false, they are sets of nameless bindings (an ACL system) that cannot be referred to and overlap other access controls on the same data object.
   */
  public Boolean getIsNamedEntity() {
    return isNamedEntity;
  }

  public void setIsNamedEntity(Boolean isNamedEntity) {
    this.isNamedEntity = isNamedEntity;
  }

  /**
   * If true, access controls can we created with this type.
   */
  public Boolean getCanBeCreated() {
    return canBeCreated;
  }

  public void setCanBeCreated(Boolean canBeCreated) {
    this.canBeCreated = canBeCreated;
  }

  /**
   * If true, access controls of this type can be assumed by a user in the data source (e.g. an Account Role in Snowflake).
   */
  public Boolean getCanBeAssumed() {
    return canBeAssumed;
  }

  public void setCanBeAssumed(Boolean canBeAssumed) {
    this.canBeAssumed = canBeAssumed;
  }

  /**
   * If true, multiple access controls of this type can be assumed by a user in the data source (e.g. an Account Role in Snowflake).
   */
  public Boolean getCanAssumeMultiple() {
    return canAssumeMultiple;
  }

  public void setCanAssumeMultiple(Boolean canAssumeMultiple) {
    this.canAssumeMultiple = canAssumeMultiple;
  }

  /**
   * Used to limit the types of WHO links that can be set on this access control.
   */
  public List<String> getAllowedWhoAccessControlTypes() {
    return allowedWhoAccessControlTypes;
  }

  public void setAllowedWhoAccessControlTypes(List<String> allowedWhoAccessControlTypes) {
    this.allowedWhoAccessControlTypes = allowedWhoAccessControlTypes;
  }

  /**
   * Optional data object type which needs to be the common parent for all data objects in the WHAT list (e.g. a Database Role in Snowflake requires all WHAT items to be from the same database).
   */
  public String getCommonParentType() {
    return commonParentType;
  }

  public void setCommonParentType(String commonParentType) {
    this.commonParentType = commonParentType;
  }

  @Override
  public String toString() {
    return "AccessControlType{isDefault='" + isDefault + "', type='" + type + "', label='" + label + "', description='" + description + "', icon='" + icon + "', isNamedEntity='" + isNamedEntity + "', canBeCreated='" + canBeCreated + "', canBeAssumed='" + canBeAssumed + "', canAssumeMultiple='" + canAssumeMultiple + "', allowedWhoAccessControlTypes='" + allowedWhoAccessControlTypes + "', commonParentType='" + commonParentType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlType that = (AccessControlType) o;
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
     * If true, this is the default access control type (when creating a new access control).
     */
    private Boolean isDefault;

    /**
     * The internal identifier for the access control type.
     */
    private String type;

    /**
     * The display label for the access control type.
     */
    private String label;

    /**
     * The description of the access control type.
     */
    private String description;

    private String icon;

    /**
     * If true, access controls of this type exist in the data source as objects with a name and members (like a role), so other access controls can refer to them. If false, they are sets of nameless bindings (an ACL system) that cannot be referred to and overlap other access controls on the same data object.
     */
    private Boolean isNamedEntity;

    /**
     * If true, access controls can we created with this type.
     */
    private Boolean canBeCreated;

    /**
     * If true, access controls of this type can be assumed by a user in the data source (e.g. an Account Role in Snowflake).
     */
    private Boolean canBeAssumed;

    /**
     * If true, multiple access controls of this type can be assumed by a user in the data source (e.g. an Account Role in Snowflake).
     */
    private Boolean canAssumeMultiple;

    /**
     * Used to limit the types of WHO links that can be set on this access control.
     */
    private List<String> allowedWhoAccessControlTypes;

    /**
     * Optional data object type which needs to be the common parent for all data objects in the WHAT list (e.g. a Database Role in Snowflake requires all WHAT items to be from the same database).
     */
    private String commonParentType;

    public AccessControlType build() {
      AccessControlType result = new AccessControlType();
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
     * If true, this is the default access control type (when creating a new access control).
     */
    public Builder isDefault(Boolean isDefault) {
      this.isDefault = isDefault;
      return this;
    }

    /**
     * The internal identifier for the access control type.
     */
    public Builder type(String type) {
      this.type = type;
      return this;
    }

    /**
     * The display label for the access control type.
     */
    public Builder label(String label) {
      this.label = label;
      return this;
    }

    /**
     * The description of the access control type.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder icon(String icon) {
      this.icon = icon;
      return this;
    }

    /**
     * If true, access controls of this type exist in the data source as objects with a name and members (like a role), so other access controls can refer to them. If false, they are sets of nameless bindings (an ACL system) that cannot be referred to and overlap other access controls on the same data object.
     */
    public Builder isNamedEntity(Boolean isNamedEntity) {
      this.isNamedEntity = isNamedEntity;
      return this;
    }

    /**
     * If true, access controls can we created with this type.
     */
    public Builder canBeCreated(Boolean canBeCreated) {
      this.canBeCreated = canBeCreated;
      return this;
    }

    /**
     * If true, access controls of this type can be assumed by a user in the data source (e.g. an Account Role in Snowflake).
     */
    public Builder canBeAssumed(Boolean canBeAssumed) {
      this.canBeAssumed = canBeAssumed;
      return this;
    }

    /**
     * If true, multiple access controls of this type can be assumed by a user in the data source (e.g. an Account Role in Snowflake).
     */
    public Builder canAssumeMultiple(Boolean canAssumeMultiple) {
      this.canAssumeMultiple = canAssumeMultiple;
      return this;
    }

    /**
     * Used to limit the types of WHO links that can be set on this access control.
     */
    public Builder allowedWhoAccessControlTypes(List<String> allowedWhoAccessControlTypes) {
      this.allowedWhoAccessControlTypes = allowedWhoAccessControlTypes;
      return this;
    }

    /**
     * Optional data object type which needs to be the common parent for all data objects in the WHAT list (e.g. a Database Role in Snowflake requires all WHAT items to be from the same database).
     */
    public Builder commonParentType(String commonParentType) {
      this.commonParentType = commonParentType;
      return this;
    }
  }
}
