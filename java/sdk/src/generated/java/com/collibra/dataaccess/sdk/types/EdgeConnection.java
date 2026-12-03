package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class EdgeConnection {
  private String edgeSiteId;

  private String id;

  private String name;

  private String description;

  private EdgeConnectionType connectionType;

  public EdgeConnection() {
  }

  public EdgeConnection(String edgeSiteId, String id, String name, String description,
      EdgeConnectionType connectionType) {
    this.edgeSiteId = edgeSiteId;
    this.id = id;
    this.name = name;
    this.description = description;
    this.connectionType = connectionType;
  }

  public String getEdgeSiteId() {
    return edgeSiteId;
  }

  public void setEdgeSiteId(String edgeSiteId) {
    this.edgeSiteId = edgeSiteId;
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

  public EdgeConnectionType getConnectionType() {
    return connectionType;
  }

  public void setConnectionType(EdgeConnectionType connectionType) {
    this.connectionType = connectionType;
  }

  @Override
  public String toString() {
    return "EdgeConnection{edgeSiteId='" + edgeSiteId + "', id='" + id + "', name='" + name + "', description='" + description + "', connectionType='" + connectionType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    EdgeConnection that = (EdgeConnection) o;
    return Objects.equals(edgeSiteId, that.edgeSiteId) &&
        Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(connectionType, that.connectionType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(edgeSiteId, id, name, description, connectionType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String edgeSiteId;

    private String id;

    private String name;

    private String description;

    private EdgeConnectionType connectionType;

    public EdgeConnection build() {
      EdgeConnection result = new EdgeConnection();
      result.edgeSiteId = this.edgeSiteId;
      result.id = this.id;
      result.name = this.name;
      result.description = this.description;
      result.connectionType = this.connectionType;
      return result;
    }

    public Builder edgeSiteId(String edgeSiteId) {
      this.edgeSiteId = edgeSiteId;
      return this;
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

    public Builder connectionType(EdgeConnectionType connectionType) {
      this.connectionType = connectionType;
      return this;
    }
  }
}
