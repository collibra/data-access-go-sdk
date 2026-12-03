package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Defines the filter options for listing users.
 */
@Generated
public class UserFilterInput {
  /**
   * Only return the users what have an account in any of the given data sources.
   */
  private List<String> dataSources;

  private String accessControl;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * Only return users of the given type. System users are excluded unless this is explicitly set to System.
   */
  private UserType type;

  /**
   * Exclude a specific fixed list of users.
   */
  private List<String> exclude;

  /**
   * Only return users that have certain tags.
   */
  private List<TagFilter> hasTags;

  /**
   * To filter users that exists or not exists as a Collibra platform user
   */
  private Boolean isCollibraUser;

  /**
   * Return only users matched by the given WHO ABAC rule. ANDed with all other filter fields (e.g. `search`, `type`, `dataSources`).
   */
  private WhoAbacRuleInput whoAbacRule;

  public UserFilterInput() {
  }

  public UserFilterInput(List<String> dataSources, String accessControl, String search,
      UserType type, List<String> exclude, List<TagFilter> hasTags, Boolean isCollibraUser,
      WhoAbacRuleInput whoAbacRule) {
    this.dataSources = dataSources;
    this.accessControl = accessControl;
    this.search = search;
    this.type = type;
    this.exclude = exclude;
    this.hasTags = hasTags;
    this.isCollibraUser = isCollibraUser;
    this.whoAbacRule = whoAbacRule;
  }

  /**
   * Only return the users what have an account in any of the given data sources.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  public String getAccessControl() {
    return accessControl;
  }

  public void setAccessControl(String accessControl) {
    this.accessControl = accessControl;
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
   * Only return users of the given type. System users are excluded unless this is explicitly set to System.
   */
  public UserType getType() {
    return type;
  }

  public void setType(UserType type) {
    this.type = type;
  }

  /**
   * Exclude a specific fixed list of users.
   */
  public List<String> getExclude() {
    return exclude;
  }

  public void setExclude(List<String> exclude) {
    this.exclude = exclude;
  }

  /**
   * Only return users that have certain tags.
   */
  public List<TagFilter> getHasTags() {
    return hasTags;
  }

  public void setHasTags(List<TagFilter> hasTags) {
    this.hasTags = hasTags;
  }

  /**
   * To filter users that exists or not exists as a Collibra platform user
   */
  public Boolean getIsCollibraUser() {
    return isCollibraUser;
  }

  public void setIsCollibraUser(Boolean isCollibraUser) {
    this.isCollibraUser = isCollibraUser;
  }

  /**
   * Return only users matched by the given WHO ABAC rule. ANDed with all other filter fields (e.g. `search`, `type`, `dataSources`).
   */
  public WhoAbacRuleInput getWhoAbacRule() {
    return whoAbacRule;
  }

  public void setWhoAbacRule(WhoAbacRuleInput whoAbacRule) {
    this.whoAbacRule = whoAbacRule;
  }

  @Override
  public String toString() {
    return "UserFilterInput{dataSources='" + dataSources + "', accessControl='" + accessControl + "', search='" + search + "', type='" + type + "', exclude='" + exclude + "', hasTags='" + hasTags + "', isCollibraUser='" + isCollibraUser + "', whoAbacRule='" + whoAbacRule + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UserFilterInput that = (UserFilterInput) o;
    return Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(accessControl, that.accessControl) &&
        Objects.equals(search, that.search) &&
        Objects.equals(type, that.type) &&
        Objects.equals(exclude, that.exclude) &&
        Objects.equals(hasTags, that.hasTags) &&
        Objects.equals(isCollibraUser, that.isCollibraUser) &&
        Objects.equals(whoAbacRule, that.whoAbacRule);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSources, accessControl, search, type, exclude, hasTags, isCollibraUser, whoAbacRule);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Only return the users what have an account in any of the given data sources.
     */
    private List<String> dataSources;

    private String accessControl;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * Only return users of the given type. System users are excluded unless this is explicitly set to System.
     */
    private UserType type;

    /**
     * Exclude a specific fixed list of users.
     */
    private List<String> exclude;

    /**
     * Only return users that have certain tags.
     */
    private List<TagFilter> hasTags;

    /**
     * To filter users that exists or not exists as a Collibra platform user
     */
    private Boolean isCollibraUser;

    /**
     * Return only users matched by the given WHO ABAC rule. ANDed with all other filter fields (e.g. `search`, `type`, `dataSources`).
     */
    private WhoAbacRuleInput whoAbacRule;

    public UserFilterInput build() {
      UserFilterInput result = new UserFilterInput();
      result.dataSources = this.dataSources;
      result.accessControl = this.accessControl;
      result.search = this.search;
      result.type = this.type;
      result.exclude = this.exclude;
      result.hasTags = this.hasTags;
      result.isCollibraUser = this.isCollibraUser;
      result.whoAbacRule = this.whoAbacRule;
      return result;
    }

    /**
     * Only return the users what have an account in any of the given data sources.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    public Builder accessControl(String accessControl) {
      this.accessControl = accessControl;
      return this;
    }

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }

    /**
     * Only return users of the given type. System users are excluded unless this is explicitly set to System.
     */
    public Builder type(UserType type) {
      this.type = type;
      return this;
    }

    /**
     * Exclude a specific fixed list of users.
     */
    public Builder exclude(List<String> exclude) {
      this.exclude = exclude;
      return this;
    }

    /**
     * Only return users that have certain tags.
     */
    public Builder hasTags(List<TagFilter> hasTags) {
      this.hasTags = hasTags;
      return this;
    }

    /**
     * To filter users that exists or not exists as a Collibra platform user
     */
    public Builder isCollibraUser(Boolean isCollibraUser) {
      this.isCollibraUser = isCollibraUser;
      return this;
    }

    /**
     * Return only users matched by the given WHO ABAC rule. ANDed with all other filter fields (e.g. `search`, `type`, `dataSources`).
     */
    public Builder whoAbacRule(WhoAbacRuleInput whoAbacRule) {
      this.whoAbacRule = whoAbacRule;
      return this;
    }
  }
}
