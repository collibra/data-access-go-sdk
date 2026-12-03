package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Defines the filter options for account lists.
 */
@Generated
public class AccountFilterInput {
  /**
   * The data sources this account should originate from.
   */
  private List<String> dataSources;

  /**
   * The users which should be associated with the account.
   */
  private List<String> users;

  /**
   * The groups the account should be in.
   */
  private List<String> accessControlGroups;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * If true, also deleted accounts will be returned.
   */
  private Boolean includeDeleted;

  public AccountFilterInput() {
  }

  public AccountFilterInput(List<String> dataSources, List<String> users,
      List<String> accessControlGroups, String search, Boolean includeDeleted) {
    this.dataSources = dataSources;
    this.users = users;
    this.accessControlGroups = accessControlGroups;
    this.search = search;
    this.includeDeleted = includeDeleted;
  }

  /**
   * The data sources this account should originate from.
   */
  public List<String> getDataSources() {
    return dataSources;
  }

  public void setDataSources(List<String> dataSources) {
    this.dataSources = dataSources;
  }

  /**
   * The users which should be associated with the account.
   */
  public List<String> getUsers() {
    return users;
  }

  public void setUsers(List<String> users) {
    this.users = users;
  }

  /**
   * The groups the account should be in.
   */
  public List<String> getAccessControlGroups() {
    return accessControlGroups;
  }

  public void setAccessControlGroups(List<String> accessControlGroups) {
    this.accessControlGroups = accessControlGroups;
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
   * If true, also deleted accounts will be returned.
   */
  public Boolean getIncludeDeleted() {
    return includeDeleted;
  }

  public void setIncludeDeleted(Boolean includeDeleted) {
    this.includeDeleted = includeDeleted;
  }

  @Override
  public String toString() {
    return "AccountFilterInput{dataSources='" + dataSources + "', users='" + users + "', accessControlGroups='" + accessControlGroups + "', search='" + search + "', includeDeleted='" + includeDeleted + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccountFilterInput that = (AccountFilterInput) o;
    return Objects.equals(dataSources, that.dataSources) &&
        Objects.equals(users, that.users) &&
        Objects.equals(accessControlGroups, that.accessControlGroups) &&
        Objects.equals(search, that.search) &&
        Objects.equals(includeDeleted, that.includeDeleted);
  }

  @Override
  public int hashCode() {
    return Objects.hash(dataSources, users, accessControlGroups, search, includeDeleted);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The data sources this account should originate from.
     */
    private List<String> dataSources;

    /**
     * The users which should be associated with the account.
     */
    private List<String> users;

    /**
     * The groups the account should be in.
     */
    private List<String> accessControlGroups;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * If true, also deleted accounts will be returned.
     */
    private Boolean includeDeleted;

    public AccountFilterInput build() {
      AccountFilterInput result = new AccountFilterInput();
      result.dataSources = this.dataSources;
      result.users = this.users;
      result.accessControlGroups = this.accessControlGroups;
      result.search = this.search;
      result.includeDeleted = this.includeDeleted;
      return result;
    }

    /**
     * The data sources this account should originate from.
     */
    public Builder dataSources(List<String> dataSources) {
      this.dataSources = dataSources;
      return this;
    }

    /**
     * The users which should be associated with the account.
     */
    public Builder users(List<String> users) {
      this.users = users;
      return this;
    }

    /**
     * The groups the account should be in.
     */
    public Builder accessControlGroups(List<String> accessControlGroups) {
      this.accessControlGroups = accessControlGroups;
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
     * If true, also deleted accounts will be returned.
     */
    public Builder includeDeleted(Boolean includeDeleted) {
      this.includeDeleted = includeDeleted;
      return this;
    }
  }
}
