package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to specify a data object type.
 */
@Generated
public class DataObjectTypeInput {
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
  private List<DataObjectTypePermissionInput> permissions;

  private List<DataObjectTypeActionInput> actions;

  private DataTypeOrigin dataOrigin = DataTypeOrigin.Internal;

  private DataObjectSharePropertiesInput shareProperties;

  /**
   * Used to map the data object type to a catalog type in Collibra. For example, a data object type 'project' for Google BigQuery could map to catalog type 'database' in Collibra.
   */
  private String catalogType;

  public DataObjectTypeInput() {
  }

  public DataObjectTypeInput(String name, String type, String label, String icon,
      List<String> children, List<DataObjectTypePermissionInput> permissions,
      List<DataObjectTypeActionInput> actions, DataTypeOrigin dataOrigin,
      DataObjectSharePropertiesInput shareProperties, String catalogType) {
    this.name = name;
    this.type = type;
    this.label = label;
    this.icon = icon;
    this.children = children;
    this.permissions = permissions;
    this.actions = actions;
    this.dataOrigin = dataOrigin;
    this.shareProperties = shareProperties;
    this.catalogType = catalogType;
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
  public List<DataObjectTypePermissionInput> getPermissions() {
    return permissions;
  }

  public void setPermissions(List<DataObjectTypePermissionInput> permissions) {
    this.permissions = permissions;
  }

  public List<DataObjectTypeActionInput> getActions() {
    return actions;
  }

  public void setActions(List<DataObjectTypeActionInput> actions) {
    this.actions = actions;
  }

  public DataTypeOrigin getDataOrigin() {
    return dataOrigin;
  }

  public void setDataOrigin(DataTypeOrigin dataOrigin) {
    this.dataOrigin = dataOrigin;
  }

  public DataObjectSharePropertiesInput getShareProperties() {
    return shareProperties;
  }

  public void setShareProperties(DataObjectSharePropertiesInput shareProperties) {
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

  @Override
  public String toString() {
    return "DataObjectTypeInput{name='" + name + "', type='" + type + "', label='" + label + "', icon='" + icon + "', children='" + children + "', permissions='" + permissions + "', actions='" + actions + "', dataOrigin='" + dataOrigin + "', shareProperties='" + shareProperties + "', catalogType='" + catalogType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectTypeInput that = (DataObjectTypeInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(type, that.type) &&
        Objects.equals(label, that.label) &&
        Objects.equals(icon, that.icon) &&
        Objects.equals(children, that.children) &&
        Objects.equals(permissions, that.permissions) &&
        Objects.equals(actions, that.actions) &&
        Objects.equals(dataOrigin, that.dataOrigin) &&
        Objects.equals(shareProperties, that.shareProperties) &&
        Objects.equals(catalogType, that.catalogType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, type, label, icon, children, permissions, actions, dataOrigin, shareProperties, catalogType);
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
    private List<DataObjectTypePermissionInput> permissions;

    private List<DataObjectTypeActionInput> actions;

    private DataTypeOrigin dataOrigin = DataTypeOrigin.Internal;

    private DataObjectSharePropertiesInput shareProperties;

    /**
     * Used to map the data object type to a catalog type in Collibra. For example, a data object type 'project' for Google BigQuery could map to catalog type 'database' in Collibra.
     */
    private String catalogType;

    public DataObjectTypeInput build() {
      DataObjectTypeInput result = new DataObjectTypeInput();
      result.name = this.name;
      result.type = this.type;
      result.label = this.label;
      result.icon = this.icon;
      result.children = this.children;
      result.permissions = this.permissions;
      result.actions = this.actions;
      result.dataOrigin = this.dataOrigin;
      result.shareProperties = this.shareProperties;
      result.catalogType = this.catalogType;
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
    public Builder permissions(List<DataObjectTypePermissionInput> permissions) {
      this.permissions = permissions;
      return this;
    }

    public Builder actions(List<DataObjectTypeActionInput> actions) {
      this.actions = actions;
      return this;
    }

    public Builder dataOrigin(DataTypeOrigin dataOrigin) {
      this.dataOrigin = dataOrigin;
      return this;
    }

    public Builder shareProperties(DataObjectSharePropertiesInput shareProperties) {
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
  }
}
