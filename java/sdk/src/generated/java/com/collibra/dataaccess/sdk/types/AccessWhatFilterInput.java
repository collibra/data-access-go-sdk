package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Defines the filter options for listing the WHAT items of an access control. When using multiple filter options, all these options need to apply to return the item.
 */
@Generated
public class AccessWhatFilterInput {
  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * If true, also deleted WHAT items are returned.
   */
  private Boolean includeDeleted;

  /**
   * List of user IDs to filter on who owns the WHAT items.
   */
  private List<String> owners;

  /**
   * Filter by which tags the WHAT item needs to have.
   */
  private List<TagFilter> hasTags;

  /**
   * Limit only to data objects in specific data sources.
   */
  private List<String> dataSources;

  private String targetDataObject;

  /**
   * Optional ABAC rule to filter the what-list on. Only applicable when requesting data objects WHAT list without unpacking
   */
  private String abacRule;

  public AccessWhatFilterInput() {
  }

  public AccessWhatFilterInput(String search, Boolean includeDeleted, List<String> owners,
      List<TagFilter> hasTags, List<String> dataSources, String targetDataObject, String abacRule) {
    this.search = search;
    this.includeDeleted = includeDeleted;
    this.owners = owners;
    this.hasTags = hasTags;
    this.dataSources = dataSources;
    this.targetDataObject = targetDataObject;
    this.abacRule = abacRule;
  }

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  /**
   * If true, also deleted WHAT items are returned.
   */
  public Boolean getIncludeDeleted() {
    return includeDeleted;
  }

  public void setIncludeDeleted(Boolean includeDeleted) {
    this.includeDeleted = includeDeleted;
  }

  /**
   * List of user IDs to filter on who owns the WHAT items.
   */
  public List<String> getOwners() {
    return owners;
  }

  public void setOwners(List<String> owners) {
    this.owners = owners;
  }

  /**
   * Filter by which tags the WHAT item needs to have.
   */
  public List<TagFilter> getHasTags() {
    return hasTags;
  }

  public void setHasTags(List<TagFilter> hasTags) {
    this.hasTags = hasTags;
  }

  /**
   * Limit only to data objects in specific data sources.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  public String getTargetDataObject() {
    return targetDataObject;
  }

  public void setTargetDataObject(String targetDataObject) {
    this.targetDataObject = targetDataObject;
  }

  /**
   * Optional ABAC rule to filter the what-list on. Only applicable when requesting data objects WHAT list without unpacking
   */
  public String getAbacRule() {
    return abacRule;
  }

  public void setAbacRule(String abacRule) {
    this.abacRule = abacRule;
  }

  @Override
  public String toString() {
    return "AccessWhatFilterInput{search='" + search + "', includeDeleted='" + includeDeleted + "', owners='" + owners + "', hasTags='" + hasTags + "', dataSources='" + dataSources + "', targetDataObject='" + targetDataObject + "', abacRule='" + abacRule + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessWhatFilterInput that = (AccessWhatFilterInput) o;
    return Objects.equals(search, that.search) &&
        Objects.equals(includeDeleted, that.includeDeleted) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(hasTags, that.hasTags) &&
        Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(targetDataObject, that.targetDataObject) &&
        Objects.equals(abacRule, that.abacRule);
  }

  @Override
  public int hashCode() {
    return Objects.hash(search, includeDeleted, owners, hasTags, dataSources, targetDataObject, abacRule);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * If true, also deleted WHAT items are returned.
     */
    private Boolean includeDeleted;

    /**
     * List of user IDs to filter on who owns the WHAT items.
     */
    private List<String> owners;

    /**
     * Filter by which tags the WHAT item needs to have.
     */
    private List<TagFilter> hasTags;

    /**
     * Limit only to data objects in specific data sources.
     */
    private List<String> dataSources;

    private String targetDataObject;

    /**
     * Optional ABAC rule to filter the what-list on. Only applicable when requesting data objects WHAT list without unpacking
     */
    private String abacRule;

    public AccessWhatFilterInput build() {
      AccessWhatFilterInput result = new AccessWhatFilterInput();
      result.search = this.search;
      result.includeDeleted = this.includeDeleted;
      result.owners = this.owners;
      result.hasTags = this.hasTags;
      result.dataSources = this.dataSources;
      result.targetDataObject = this.targetDataObject;
      result.abacRule = this.abacRule;
      return result;
    }

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }

    /**
     * If true, also deleted WHAT items are returned.
     */
    public Builder includeDeleted(Boolean includeDeleted) {
      this.includeDeleted = includeDeleted;
      return this;
    }

    /**
     * List of user IDs to filter on who owns the WHAT items.
     */
    public Builder owners(List<String> owners) {
      this.owners = owners;
      return this;
    }

    /**
     * Filter by which tags the WHAT item needs to have.
     */
    public Builder hasTags(List<TagFilter> hasTags) {
      this.hasTags = hasTags;
      return this;
    }

    /**
     * Limit only to data objects in specific data sources.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    public Builder targetDataObject(String targetDataObject) {
      this.targetDataObject = targetDataObject;
      return this;
    }

    /**
     * Optional ABAC rule to filter the what-list on. Only applicable when requesting data objects WHAT list without unpacking
     */
    public Builder abacRule(String abacRule) {
      this.abacRule = abacRule;
      return this;
    }
  }
}
