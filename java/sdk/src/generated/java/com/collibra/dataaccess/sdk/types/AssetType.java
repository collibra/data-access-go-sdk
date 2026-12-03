package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The DGC asset type metadata needed to render an asset in the UI.
 */
@Generated
public class AssetType {
  private String id;

  private String name;

  private String description;

  private String acronym;

  private String color;

  private String icon;

  private String symbolType;

  public AssetType() {
  }

  public AssetType(String id, String name, String description, String acronym, String color,
      String icon, String symbolType) {
    this.id = id;
    this.name = name;
    this.description = description;
    this.acronym = acronym;
    this.color = color;
    this.icon = icon;
    this.symbolType = symbolType;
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

  public String getAcronym() {
    return acronym;
  }

  public void setAcronym(String acronym) {
    this.acronym = acronym;
  }

  public String getColor() {
    return color;
  }

  public void setColor(String color) {
    this.color = color;
  }

  public String getIcon() {
    return icon;
  }

  public void setIcon(String icon) {
    this.icon = icon;
  }

  public String getSymbolType() {
    return symbolType;
  }

  public void setSymbolType(String symbolType) {
    this.symbolType = symbolType;
  }

  @Override
  public String toString() {
    return "AssetType{id='" + id + "', name='" + name + "', description='" + description + "', acronym='" + acronym + "', color='" + color + "', icon='" + icon + "', symbolType='" + symbolType + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AssetType that = (AssetType) o;
    return Objects.equals(id, that.id) &&
        Objects.equals(name, that.name) &&
        Objects.equals(description, that.description) &&
        Objects.equals(acronym, that.acronym) &&
        Objects.equals(color, that.color) &&
        Objects.equals(icon, that.icon) &&
        Objects.equals(symbolType, that.symbolType);
  }

  @Override
  public int hashCode() {
    return Objects.hash(id, name, description, acronym, color, icon, symbolType);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String id;

    private String name;

    private String description;

    private String acronym;

    private String color;

    private String icon;

    private String symbolType;

    public AssetType build() {
      AssetType result = new AssetType();
      result.id = this.id;
      result.name = this.name;
      result.description = this.description;
      result.acronym = this.acronym;
      result.color = this.color;
      result.icon = this.icon;
      result.symbolType = this.symbolType;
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

    public Builder acronym(String acronym) {
      this.acronym = acronym;
      return this;
    }

    public Builder color(String color) {
      this.color = color;
      return this;
    }

    public Builder icon(String icon) {
      this.icon = icon;
      return this;
    }

    public Builder symbolType(String symbolType) {
      this.symbolType = symbolType;
      return this;
    }
  }
}
