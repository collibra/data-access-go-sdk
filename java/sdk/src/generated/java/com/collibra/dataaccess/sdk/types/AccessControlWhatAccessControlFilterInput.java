package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Defines the sorting configuration for the access control WHAT list (access controls).
 */
@Generated
public class AccessControlWhatAccessControlFilterInput {
  private List<AccessControlAction> actions;

  private List<String> categories;

  private List<String> owners;

  private List<TagFilter> hasTags;

  private String search;

  /**
   * Limit only to access controls linked to any of the given data sources.
   */
  private List<String> dataSources;

  /**
   * Narrow the list to inverse WHO links provisioned by a specific source. Pass `Internal` to return only Raito-managed inheritance, or `Scim` for SCIM-provisioned links.
   */
  private AccessWhoSource whoSource;

  public AccessControlWhatAccessControlFilterInput() {
  }

  public AccessControlWhatAccessControlFilterInput(List<AccessControlAction> actions,
      List<String> categories, List<String> owners, List<TagFilter> hasTags, String search,
      List<String> dataSources, AccessWhoSource whoSource) {
    this.actions = actions;
    this.categories = categories;
    this.owners = owners;
    this.hasTags = hasTags;
    this.search = search;
    this.dataSources = dataSources;
    this.whoSource = whoSource;
  }

  public List<AccessControlAction> getActions() {
    return actions;
  }

  public void setActions(List<AccessControlAction> actions) {
    this.actions = actions;
  }

  public List<String> getCategories() {
    return categories;
  }

  public void setCategories(List<String> categories) {
    this.categories = categories;
  }

  public List<String> getOwners() {
    return owners;
  }

  public void setOwners(List<String> owners) {
    this.owners = owners;
  }

  public List<TagFilter> getHasTags() {
    return hasTags;
  }

  public void setHasTags(List<TagFilter> hasTags) {
    this.hasTags = hasTags;
  }

  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  /**
   * Limit only to access controls linked to any of the given data sources.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * Narrow the list to inverse WHO links provisioned by a specific source. Pass `Internal` to return only Raito-managed inheritance, or `Scim` for SCIM-provisioned links.
   */
  public AccessWhoSource getWhoSource() {
    return whoSource;
  }

  public void setWhoSource(AccessWhoSource whoSource) {
    this.whoSource = whoSource;
  }

  @Override
  public String toString() {
    return "AccessControlWhatAccessControlFilterInput{actions='" + actions + "', categories='" + categories + "', owners='" + owners + "', hasTags='" + hasTags + "', search='" + search + "', dataSources='" + dataSources + "', whoSource='" + whoSource + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlWhatAccessControlFilterInput that = (AccessControlWhatAccessControlFilterInput) o;
    return Objects.equals(actions, that.actions) &&
        Objects.equals(categories, that.categories) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(hasTags, that.hasTags) &&
        Objects.equals(search, that.search) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(whoSource, that.whoSource);
  }

  @Override
  public int hashCode() {
    return Objects.hash(actions, categories, owners, hasTags, search, dataSources, whoSource);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private List<AccessControlAction> actions;

    private List<String> categories;

    private List<String> owners;

    private List<TagFilter> hasTags;

    private String search;

    /**
     * Limit only to access controls linked to any of the given data sources.
     */
    private List<String> dataSources;

    /**
     * Narrow the list to inverse WHO links provisioned by a specific source. Pass `Internal` to return only Raito-managed inheritance, or `Scim` for SCIM-provisioned links.
     */
    private AccessWhoSource whoSource;

    public AccessControlWhatAccessControlFilterInput build() {
      AccessControlWhatAccessControlFilterInput result = new AccessControlWhatAccessControlFilterInput();
      result.actions = this.actions;
      result.categories = this.categories;
      result.owners = this.owners;
      result.hasTags = this.hasTags;
      result.search = this.search;
      result.dataSources = this.dataSources;
      result.whoSource = this.whoSource;
      return result;
    }

    public Builder actions(List<AccessControlAction> actions) {
      this.actions = actions;
      return this;
    }

    public Builder categories(List<String> categories) {
      this.categories = categories;
      return this;
    }

    public Builder owners(List<String> owners) {
      this.owners = owners;
      return this;
    }

    public Builder hasTags(List<TagFilter> hasTags) {
      this.hasTags = hasTags;
      return this;
    }

    public Builder search(String search) {
      this.search = search;
      return this;
    }

    /**
     * Limit only to access controls linked to any of the given data sources.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * Narrow the list to inverse WHO links provisioned by a specific source. Pass `Internal` to return only Raito-managed inheritance, or `Scim` for SCIM-provisioned links.
     */
    public Builder whoSource(AccessWhoSource whoSource) {
      this.whoSource = whoSource;
      return this;
    }
  }
}
