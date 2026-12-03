package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Describes a data object type (e.g. table, schema, column, folder, file ...).
 */
@Generated
public class DataObjectType {
  /**
   * The unique name of the data object type within the data source.
   */
  private String name;

  /**
   * The name of the type of the data object type. This is used to group similar data object types in the same table in the user interface. For example, `external-table`, `table` and `special-table` could all have type `table`.
   */
  private String type;

  /**
   * The display label for this data object type.
   */
  private String label;

  private String icon;

  /**
   * The data object types that can be a child of this data object type (referenced by the `name` field).
   */
  private List<String> children;

  /**
   * The permissions which are applicable on this data object type.
   */
  private List<DataObjectTypePermission> permissions;

  /**
   * The global permissions which are applicable on this data object type.
   */
  private List<DataObjectTypeGlobalPermission> globalPermissions;

  /**
   * If false, no permissions can be set on this data object type (also not inherited from the parents). For example, a `column` typically doesn't have permissions.
   */
  private Boolean canHavePermissions;

  private DataTypeOrigin dataOrigin;

  private boolean insightsAvailable;

  private DataObjectShareProperties shareProperties;

  /**
   * Used to map the data object type to a catalog type in Collibra. For example, a data object type 'project' for Google BigQuery could map to catalog type 'database' in Collibra.
   */
  private String catalogType;

  /**
   * If true, the data object type can be used as what item of a mask
   */
  private boolean canBeMasked;

  /**
   * If true, the data object type can be used as what item of a filter
   */
  private boolean canBeFiltered;

  public DataObjectType() {
  }

  public DataObjectType(String name, String type, String label, String icon, List<String> children,
      List<DataObjectTypePermission> permissions,
      List<DataObjectTypeGlobalPermission> globalPermissions, Boolean canHavePermissions,
      DataTypeOrigin dataOrigin, boolean insightsAvailable,
      DataObjectShareProperties shareProperties, String catalogType, boolean canBeMasked,
      boolean canBeFiltered) {
    this.name = name;
    this.type = type;
    this.label = label;
    this.icon = icon;
    this.children = children;
    this.permissions = permissions;
    this.globalPermissions = globalPermissions;
    this.canHavePermissions = canHavePermissions;
    this.dataOrigin = dataOrigin;
    this.insightsAvailable = insightsAvailable;
    this.shareProperties = shareProperties;
    this.catalogType = catalogType;
    this.canBeMasked = canBeMasked;
    this.canBeFiltered = canBeFiltered;
  }

  /**
   * The unique name of the data object type within the data source.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The name of the type of the data object type. This is used to group similar data object types in the same table in the user interface. For example, `external-table`, `table` and `special-table` could all have type `table`.
   */
  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  /**
   * The display label for this data object type.
   */
  public String getLabel() {
    return label;
  }

  public void setLabel(String label) {
    this.label = label;
  }

  public String getIcon() {
    return icon;
  }

  public void setIcon(String icon) {
    this.icon = icon;
  }

  /**
   * The data object types that can be a child of this data object type (referenced by the `name` field).
   */
  public List<String> getChildren() {
    return children;
  }

  public void setChildren(List<String> children) {
    this.children = children;
  }

  /**
   * The permissions which are applicable on this data object type.
   */
  public List<DataObjectTypePermission> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<DataObjectTypePermission> permissions) {
    this.permissions = permissions;
  }

  /**
   * The global permissions which are applicable on this data object type.
   */
  public List<DataObjectTypeGlobalPermission> getGlobalPermissions() {
    return globalPermissions;
  }

  public void setGlobalPermissions(List<DataObjectTypeGlobalPermission> globalPermissions) {
    this.globalPermissions = globalPermissions;
  }

  /**
   * If false, no permissions can be set on this data object type (also not inherited from the parents). For example, a `column` typically doesn't have permissions.
   */
  public Boolean getCanHavePermissions() {
    return canHavePermissions;
  }

  public void setCanHavePermissions(Boolean canHavePermissions) {
    this.canHavePermissions = canHavePermissions;
  }

  public DataTypeOrigin getDataOrigin() {
    return dataOrigin;
  }

  public void setDataOrigin(DataTypeOrigin dataOrigin) {
    this.dataOrigin = dataOrigin;
  }

  public boolean getInsightsAvailable() {
    return insightsAvailable;
  }

  public void setInsightsAvailable(boolean insightsAvailable) {
    this.insightsAvailable = insightsAvailable;
  }

  public DataObjectShareProperties getShareProperties() {
    return shareProperties;
  }

  public void setShareProperties(DataObjectShareProperties shareProperties) {
    this.shareProperties = shareProperties;
  }

  /**
   * Used to map the data object type to a catalog type in Collibra. For example, a data object type 'project' for Google BigQuery could map to catalog type 'database' in Collibra.
   */
  public String getCatalogType() {
    return catalogType;
  }

  public void setCatalogType(String catalogType) {
    this.catalogType = catalogType;
  }

  /**
   * If true, the data object type can be used as what item of a mask
   */
  public boolean getCanBeMasked() {
    return canBeMasked;
  }

  public void setCanBeMasked(boolean canBeMasked) {
    this.canBeMasked = canBeMasked;
  }

  /**
   * If true, the data object type can be used as what item of a filter
   */
  public boolean getCanBeFiltered() {
    return canBeFiltered;
  }

  public void setCanBeFiltered(boolean canBeFiltered) {
    this.canBeFiltered = canBeFiltered;
  }

  @Override
  public String toString() {
    return "DataObjectType{name='" + name + "', type='" + type + "', label='" + label + "', icon='" + icon + "', children='" + children + "', permissions='" + permissions + "', globalPermissions='" + globalPermissions + "', canHavePermissions='" + canHavePermissions + "', dataOrigin='" + dataOrigin + "', insightsAvailable='" + insightsAvailable + "', shareProperties='" + shareProperties + "', catalogType='" + catalogType + "', canBeMasked='" + canBeMasked + "', canBeFiltered='" + canBeFiltered + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectType that = (DataObjectType) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(type, that.type) &&
        Objects.equals(label, that.label) &&
        Objects.equals(icon, that.icon) &&
        Objects.equals(children, that.children) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(globalPermissions, that.globalPermissions) &&
        Objects.equals(canHavePermissions, that.canHavePermissions) &&
        Objects.equals(dataOrigin, that.dataOrigin) &&
        insightsAvailable == that.insightsAvailable &&
        Objects.equals(shareProperties, that.shareProperties) &&
        Objects.equals(catalogType, that.catalogType) &&
        canBeMasked == that.canBeMasked &&
        canBeFiltered == that.canBeFiltered;
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, type, label, icon, children, permissions, globalPermissions, canHavePermissions, dataOrigin, insightsAvailable, shareProperties, catalogType, canBeMasked, canBeFiltered);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The unique name of the data object type within the data source.
     */
    private String name;

    /**
     * The name of the type of the data object type. This is used to group similar data object types in the same table in the user interface. For example, `external-table`, `table` and `special-table` could all have type `table`.
     */
    private String type;

    /**
     * The display label for this data object type.
     */
    private String label;

    private String icon;

    /**
     * The data object types that can be a child of this data object type (referenced by the `name` field).
     */
    private List<String> children;

    /**
     * The permissions which are applicable on this data object type.
     */
    private List<DataObjectTypePermission> permissions;

    /**
     * The global permissions which are applicable on this data object type.
     */
    private List<DataObjectTypeGlobalPermission> globalPermissions;

    /**
     * If false, no permissions can be set on this data object type (also not inherited from the parents). For example, a `column` typically doesn't have permissions.
     */
    private Boolean canHavePermissions;

    private DataTypeOrigin dataOrigin;

    private boolean insightsAvailable;

    private DataObjectShareProperties shareProperties;

    /**
     * Used to map the data object type to a catalog type in Collibra. For example, a data object type 'project' for Google BigQuery could map to catalog type 'database' in Collibra.
     */
    private String catalogType;

    /**
     * If true, the data object type can be used as what item of a mask
     */
    private boolean canBeMasked;

    /**
     * If true, the data object type can be used as what item of a filter
     */
    private boolean canBeFiltered;

    public DataObjectType build() {
      DataObjectType result = new DataObjectType();
      result.name = this.name;
      result.type = this.type;
      result.label = this.label;
      result.icon = this.icon;
      result.children = this.children;
      result.permissions = this.permissions;
      result.globalPermissions = this.globalPermissions;
      result.canHavePermissions = this.canHavePermissions;
      result.dataOrigin = this.dataOrigin;
      result.insightsAvailable = this.insightsAvailable;
      result.shareProperties = this.shareProperties;
      result.catalogType = this.catalogType;
      result.canBeMasked = this.canBeMasked;
      result.canBeFiltered = this.canBeFiltered;
      return result;
    }

    /**
     * The unique name of the data object type within the data source.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The name of the type of the data object type. This is used to group similar data object types in the same table in the user interface. For example, `external-table`, `table` and `special-table` could all have type `table`.
     */
    public Builder type(String type) {
      this.type = type;
      return this;
    }

    /**
     * The display label for this data object type.
     */
    public Builder label(String label) {
      this.label = label;
      return this;
    }

    public Builder icon(String icon) {
      this.icon = icon;
      return this;
    }

    /**
     * The data object types that can be a child of this data object type (referenced by the `name` field).
     */
    public Builder children(List<String> children) {
      this.children = children;
      return this;
    }

    /**
     * The permissions which are applicable on this data object type.
     */
    public Builder permissions(List<DataObjectTypePermission> permissions) {
      this.permissions = permissions;
      return this;
    }

    /**
     * The global permissions which are applicable on this data object type.
     */
    public Builder globalPermissions(List<DataObjectTypeGlobalPermission> globalPermissions) {
      this.globalPermissions = globalPermissions;
      return this;
    }

    /**
     * If false, no permissions can be set on this data object type (also not inherited from the parents). For example, a `column` typically doesn't have permissions.
     */
    public Builder canHavePermissions(Boolean canHavePermissions) {
      this.canHavePermissions = canHavePermissions;
      return this;
    }

    public Builder dataOrigin(DataTypeOrigin dataOrigin) {
      this.dataOrigin = dataOrigin;
      return this;
    }

    public Builder insightsAvailable(boolean insightsAvailable) {
      this.insightsAvailable = insightsAvailable;
      return this;
    }

    public Builder shareProperties(DataObjectShareProperties shareProperties) {
      this.shareProperties = shareProperties;
      return this;
    }

    /**
     * Used to map the data object type to a catalog type in Collibra. For example, a data object type 'project' for Google BigQuery could map to catalog type 'database' in Collibra.
     */
    public Builder catalogType(String catalogType) {
      this.catalogType = catalogType;
      return this;
    }

    /**
     * If true, the data object type can be used as what item of a mask
     */
    public Builder canBeMasked(boolean canBeMasked) {
      this.canBeMasked = canBeMasked;
      return this;
    }

    /**
     * If true, the data object type can be used as what item of a filter
     */
    public Builder canBeFiltered(boolean canBeFiltered) {
      this.canBeFiltered = canBeFiltered;
      return this;
    }
  }
}
