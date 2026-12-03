package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * Input object for creating or updating a data source.
 */
@Generated
public class DataSourceInput {
  /**
   * The display name of the data source.
   */
  private String name;

  /**
   * The description of the data source.
   */
  private String description;

  /**
   * The optional parent data source.
   */
  private String _parent;

  private Boolean canRequestAccess;

  private List<String> canRequestAccessToTypes;

  /**
   * The synchronization schedule configuration.
   */
  private DataSourceSyncScheduleInput syncSchedule;

  /**
   * The optional UUID of the system asset from Collibra Catalog this data source corresponds with. Pass 00000000-0000-0000-0000-000000000000 to clear.
   */
  private UUID catalogSystemId;

  /**
   * type indicates the type of data source (Snowflake, BigQuery, etc.).
   */
  private String type;

  /**
   * The ID of the Edge Site associated with this data source.
   */
  private String edgeSiteId;

  /**
   * The ID of the Edge Connection associated with this data source.
   */
  private String edgeConnectionId;

  public DataSourceInput() {
  }

  public DataSourceInput(String name, String description, String _parent, Boolean canRequestAccess,
      List<String> canRequestAccessToTypes, DataSourceSyncScheduleInput syncSchedule,
      UUID catalogSystemId, String type, String edgeSiteId, String edgeConnectionId) {
    this.name = name;
    this.description = description;
    this._parent = _parent;
    this.canRequestAccess = canRequestAccess;
    this.canRequestAccessToTypes = canRequestAccessToTypes;
    this.syncSchedule = syncSchedule;
    this.catalogSystemId = catalogSystemId;
    this.type = type;
    this.edgeSiteId = edgeSiteId;
    this.edgeConnectionId = edgeConnectionId;
  }

  /**
   * The display name of the data source.
   */
  public String getName() {
    return name;
  }

  public void setName(String name) {
    this.name = name;
  }

  /**
   * The description of the data source.
   */
  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  /**
   * The optional parent data source.
   */
  public String getParent() {
    return _parent;
  }

  public void setParent(String _parent) {
    this._parent = _parent;
  }

  public Boolean getCanRequestAccess() {
    return canRequestAccess;
  }

  public void setCanRequestAccess(Boolean canRequestAccess) {
    this.canRequestAccess = canRequestAccess;
  }

  public List<String> getCanRequestAccessToTypes() {
    return canRequestAccessToTypes;
  }

  public void setCanRequestAccessToTypes(List<String> canRequestAccessToTypes) {
    this.canRequestAccessToTypes = canRequestAccessToTypes;
  }

  /**
   * The synchronization schedule configuration.
   */
  public DataSourceSyncScheduleInput getSyncSchedule() {
    return syncSchedule;
  }

  public void setSyncSchedule(DataSourceSyncScheduleInput syncSchedule) {
    this.syncSchedule = syncSchedule;
  }

  /**
   * The optional UUID of the system asset from Collibra Catalog this data source corresponds with. Pass 00000000-0000-0000-0000-000000000000 to clear.
   */
  public UUID getCatalogSystemId() {
    return catalogSystemId;
  }

  public void setCatalogSystemId(UUID catalogSystemId) {
    this.catalogSystemId = catalogSystemId;
  }

  /**
   * type indicates the type of data source (Snowflake, BigQuery, etc.).
   */
  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  /**
   * The ID of the Edge Site associated with this data source.
   */
  public String getEdgeSiteId() {
    return edgeSiteId;
  }

  public void setEdgeSiteId(String edgeSiteId) {
    this.edgeSiteId = edgeSiteId;
  }

  /**
   * The ID of the Edge Connection associated with this data source.
   */
  public String getEdgeConnectionId() {
    return edgeConnectionId;
  }

  public void setEdgeConnectionId(String edgeConnectionId) {
    this.edgeConnectionId = edgeConnectionId;
  }

  @Override
  public String toString() {
    return "DataSourceInput{name='" + name + "', description='" + description + "', parent='" + _parent + "', canRequestAccess='" + canRequestAccess + "', canRequestAccessToTypes='" + canRequestAccessToTypes + "', syncSchedule='" + syncSchedule + "', catalogSystemId='" + catalogSystemId + "', type='" + type + "', edgeSiteId='" + edgeSiteId + "', edgeConnectionId='" + edgeConnectionId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataSourceInput that = (DataSourceInput) o;
    return Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(_parent, that._parent) &&
        Objects.equals(canRequestAccess, that.canRequestAccess) &&
        Objects.equals(canRequestAccessToTypes, that.canRequestAccessToTypes) &&
        Objects.equals(syncSchedule, that.syncSchedule) &&
        Objects.equals(catalogSystemId, that.catalogSystemId) &&
        Objects.equals(type, that.type) &&
        Objects.equals(edgeSiteId, that.edgeSiteId) &&
        Objects.equals(edgeConnectionId, that.edgeConnectionId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name, description, _parent, canRequestAccess, canRequestAccessToTypes, syncSchedule, catalogSystemId, type, edgeSiteId, edgeConnectionId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The display name of the data source.
     */
    private String name;

    /**
     * The description of the data source.
     */
    private String description;

    /**
     * The optional parent data source.
     */
    private String _parent;

    private Boolean canRequestAccess;

    private List<String> canRequestAccessToTypes;

    /**
     * The synchronization schedule configuration.
     */
    private DataSourceSyncScheduleInput syncSchedule;

    /**
     * The optional UUID of the system asset from Collibra Catalog this data source corresponds with. Pass 00000000-0000-0000-0000-000000000000 to clear.
     */
    private UUID catalogSystemId;

    /**
     * type indicates the type of data source (Snowflake, BigQuery, etc.).
     */
    private String type;

    /**
     * The ID of the Edge Site associated with this data source.
     */
    private String edgeSiteId;

    /**
     * The ID of the Edge Connection associated with this data source.
     */
    private String edgeConnectionId;

    public DataSourceInput build() {
      DataSourceInput result = new DataSourceInput();
      result.name = this.name;
      result.description = this.description;
      result._parent = this._parent;
      result.canRequestAccess = this.canRequestAccess;
      result.canRequestAccessToTypes = this.canRequestAccessToTypes;
      result.syncSchedule = this.syncSchedule;
      result.catalogSystemId = this.catalogSystemId;
      result.type = this.type;
      result.edgeSiteId = this.edgeSiteId;
      result.edgeConnectionId = this.edgeConnectionId;
      return result;
    }

    /**
     * The display name of the data source.
     */
    public Builder name(String name) {
      this.name = name;
      return this;
    }

    /**
     * The description of the data source.
     */
    public Builder description(String description) {
      this.description = description;
      return this;
    }

    /**
     * The optional parent data source.
     */
    public Builder _parent(String _parent) {
      this._parent = _parent;
      return this;
    }

    public Builder canRequestAccess(Boolean canRequestAccess) {
      this.canRequestAccess = canRequestAccess;
      return this;
    }

    public Builder canRequestAccessToTypes(List<String> canRequestAccessToTypes) {
      this.canRequestAccessToTypes = canRequestAccessToTypes;
      return this;
    }

    /**
     * The synchronization schedule configuration.
     */
    public Builder syncSchedule(DataSourceSyncScheduleInput syncSchedule) {
      this.syncSchedule = syncSchedule;
      return this;
    }

    /**
     * The optional UUID of the system asset from Collibra Catalog this data source corresponds with. Pass 00000000-0000-0000-0000-000000000000 to clear.
     */
    public Builder catalogSystemId(UUID catalogSystemId) {
      this.catalogSystemId = catalogSystemId;
      return this;
    }

    /**
     * type indicates the type of data source (Snowflake, BigQuery, etc.).
     */
    public Builder type(String type) {
      this.type = type;
      return this;
    }

    /**
     * The ID of the Edge Site associated with this data source.
     */
    public Builder edgeSiteId(String edgeSiteId) {
      this.edgeSiteId = edgeSiteId;
      return this;
    }

    /**
     * The ID of the Edge Connection associated with this data source.
     */
    public Builder edgeConnectionId(String edgeConnectionId) {
      this.edgeConnectionId = edgeConnectionId;
      return this;
    }
  }
}
