package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class CanLinkFilter {
  private AccessControlAction action;

  private String category;

  private List<DataSourceTypeInfo> dataSources;

  private String accessControlId;

  private List<String> whoAccessControls;

  private List<String> whatAccessControls;

  public CanLinkFilter() {
  }

  public CanLinkFilter(AccessControlAction action, String category,
      List<DataSourceTypeInfo> dataSources, String accessControlId, List<String> whoAccessControls,
      List<String> whatAccessControls) {
    this.action = action;
    this.category = category;
    this.dataSources = dataSources;
    this.accessControlId = accessControlId;
    this.whoAccessControls = whoAccessControls;
    this.whatAccessControls = whatAccessControls;
  }

  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  public String getCategory() {
    return category;
  }

  public void setCategory(String category) {
    this.category = category;
  }

  public List<DataSourceTypeInfo> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<DataSourceTypeInfo> dataSources) {
    this.dataSources = dataSources;
  }

  public String getAccessControlId() {
    return accessControlId;
  }

  public void setAccessControlId(String accessControlId) {
    this.accessControlId = accessControlId;
  }

  public List<String> getWhoAccessControls() {
    return whoAccessControls;
  }

  public void setWhoAccessControls(List<String> whoAccessControls) {
    this.whoAccessControls = whoAccessControls;
  }

  public List<String> getWhatAccessControls() {
    return whatAccessControls;
  }

  public void setWhatAccessControls(List<String> whatAccessControls) {
    this.whatAccessControls = whatAccessControls;
  }

  @Override
  public String toString() {
    return "CanLinkFilter{action='" + action + "', category='" + category + "', dataSources='" + dataSources + "', accessControlId='" + accessControlId + "', whoAccessControls='" + whoAccessControls + "', whatAccessControls='" + whatAccessControls + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    CanLinkFilter that = (CanLinkFilter) o;
    return Objects.equals(action, that.action) &&
        Objects.equals(category, that.category) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(accessControlId, that.accessControlId) &&
        Objects.equals(whoAccessControls, that.whoAccessControls) &&
        Objects.equals(whatAccessControls, that.whatAccessControls);
  }

  @Override
  public int hashCode() {
    return Objects.hash(action, category, dataSources, accessControlId, whoAccessControls, whatAccessControls);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private AccessControlAction action;

    private String category;

    private List<DataSourceTypeInfo> dataSources;

    private String accessControlId;

    private List<String> whoAccessControls;

    private List<String> whatAccessControls;

    public CanLinkFilter build() {
      CanLinkFilter result = new CanLinkFilter();
      result.action = this.action;
      result.category = this.category;
      result.dataSources = this.dataSources;
      result.accessControlId = this.accessControlId;
      result.whoAccessControls = this.whoAccessControls;
      result.whatAccessControls = this.whatAccessControls;
      return result;
    }

    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    public Builder category(String category) {
      this.category = category;
      return this;
    }

    public Builder dataSources(List<DataSourceTypeInfo> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    public Builder accessControlId(String accessControlId) {
      this.accessControlId = accessControlId;
      return this;
    }

    public Builder whoAccessControls(List<String> whoAccessControls) {
      this.whoAccessControls = whoAccessControls;
      return this;
    }

    public Builder whatAccessControls(List<String> whatAccessControls) {
      this.whatAccessControls = whatAccessControls;
      return this;
    }
  }
}
