package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class DataObjectImport {
  private String externalId;

  private String name;

  private String fullName;

  private String type;

  private String description = "";

  private String parentExternalId;

  private List<TagImport> tags;

  private String dataType;

  private String shareProviderIdentifier;

  private String shareIdentifier;

  public DataObjectImport() {
  }

  public DataObjectImport(String externalId, String name, String fullName, String type,
      String description, String parentExternalId, List<TagImport> tags, String dataType,
      String shareProviderIdentifier, String shareIdentifier) {
    this.externalId = externalId;
    this.name = name;
    this.fullName = fullName;
    this.type = type;
    this.description = description;
    this.parentExternalId = parentExternalId;
    this.tags = tags;
    this.dataType = dataType;
    this.shareProviderIdentifier = shareProviderIdentifier;
    this.shareIdentifier = shareIdentifier;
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

  public String getFullName() {
    return fullName;
  }

  public void setFullName(String fullName) {
    this.fullName = fullName;
  }

  public String getType() {
    return type;
  }

  public void setType(String type) {
    this.type = type;
  }

  public String getDescription() {
    return description;
  }

  public void setDescription(String description) {
    this.description = description;
  }

  public String getParentExternalId() {
    return parentExternalId;
  }

  public void setParentExternalId(String parentExternalId) {
    this.parentExternalId = parentExternalId;
  }

  public List<TagImport> getTags() {
    return tags;
  }

  public void setTags(List<TagImport> tags) {
    this.tags = tags;
  }

  public String getDataType() {
    return dataType;
  }

  public void setDataType(String dataType) {
    this.dataType = dataType;
  }

  public String getShareProviderIdentifier() {
    return shareProviderIdentifier;
  }

  public void setShareProviderIdentifier(String shareProviderIdentifier) {
    this.shareProviderIdentifier = shareProviderIdentifier;
  }

  public String getShareIdentifier() {
    return shareIdentifier;
  }

  public void setShareIdentifier(String shareIdentifier) {
    this.shareIdentifier = shareIdentifier;
  }

  @Override
  public String toString() {
    return "DataObjectImport{externalId='" + externalId + "', name='" + name + "', fullName='" + fullName + "', type='" + type + "', description='" + description + "', parentExternalId='" + parentExternalId + "', tags='" + tags + "', dataType='" + dataType + "', shareProviderIdentifier='" + shareProviderIdentifier + "', shareIdentifier='" + shareIdentifier + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectImport that = (DataObjectImport) o;
    return Objects.equals(externalId, that.externalId) &&
        Objects.equals(name, that.name) &&
        Objects.equals(fullName, that.fullName) &&
        Objects.equals(type, that.type) &&
        Objects.equals(description, that.description) &&
        Objects.equals(parentExternalId, that.parentExternalId) &&
        Objects.equals(tags, that.tags) &&
        Objects.equals(dataType, that.dataType) &&
        Objects.equals(shareProviderIdentifier, that.shareProviderIdentifier) &&
        Objects.equals(shareIdentifier, that.shareIdentifier);
  }

  @Override
  public int hashCode() {
    return Objects.hash(externalId, name, fullName, type, description, parentExternalId, tags, dataType, shareProviderIdentifier, shareIdentifier);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String externalId;

    private String name;

    private String fullName;

    private String type;

    private String description = "";

    private String parentExternalId;

    private List<TagImport> tags;

    private String dataType;

    private String shareProviderIdentifier;

    private String shareIdentifier;

    public DataObjectImport build() {
      DataObjectImport result = new DataObjectImport();
      result.externalId = this.externalId;
      result.name = this.name;
      result.fullName = this.fullName;
      result.type = this.type;
      result.description = this.description;
      result.parentExternalId = this.parentExternalId;
      result.tags = this.tags;
      result.dataType = this.dataType;
      result.shareProviderIdentifier = this.shareProviderIdentifier;
      result.shareIdentifier = this.shareIdentifier;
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

    public Builder fullName(String fullName) {
      this.fullName = fullName;
      return this;
    }

    public Builder type(String type) {
      this.type = type;
      return this;
    }

    public Builder description(String description) {
      this.description = description;
      return this;
    }

    public Builder parentExternalId(String parentExternalId) {
      this.parentExternalId = parentExternalId;
      return this;
    }

    public Builder tags(List<TagImport> tags) {
      this.tags = tags;
      return this;
    }

    public Builder dataType(String dataType) {
      this.dataType = dataType;
      return this;
    }

    public Builder shareProviderIdentifier(String shareProviderIdentifier) {
      this.shareProviderIdentifier = shareProviderIdentifier;
      return this;
    }

    public Builder shareIdentifier(String shareIdentifier) {
      this.shareIdentifier = shareIdentifier;
      return this;
    }
  }
}
