package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class AccessControlForUserFilterInput {
  /**
   * Limit the actions the access controls must have.
   */
  private List<AccessControlAction> actions;

  /**
   * Limit the access controls to grants in one of the given categories.
   */
  private List<String> categories;

  /**
   * Limit the states the access controls must have.
   */
  private List<AccessControlState> states;

  /**
   * To only filter external or internal access controls.
   */
  private Boolean external;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * Limit to access controls in the given data source.
   */
  private String dataSource;

  private Boolean canEditWho;

  private Boolean canEditWhat;

  /**
   * If true, also the access controls where the user is part of a promise (but not granted) are returned.
   */
  private Boolean userPartOfPromise;

  public AccessControlForUserFilterInput() {
  }

  public AccessControlForUserFilterInput(List<AccessControlAction> actions, List<String> categories,
      List<AccessControlState> states, Boolean external, String search, String dataSource,
      Boolean canEditWho, Boolean canEditWhat, Boolean userPartOfPromise) {
    this.actions = actions;
    this.categories = categories;
    this.states = states;
    this.external = external;
    this.search = search;
    this.dataSource = dataSource;
    this.canEditWho = canEditWho;
    this.canEditWhat = canEditWhat;
    this.userPartOfPromise = userPartOfPromise;
  }

  /**
   * Limit the actions the access controls must have.
   */
  public List<AccessControlAction> getActions() {
    return actions;
  }

  public void setActions(List<AccessControlAction> actions) {
    this.actions = actions;
  }

  /**
   * Limit the access controls to grants in one of the given categories.
   */
  public List<String> getCategories() {
    return categories;
  }

  public void setCategories(List<String> categories) {
    this.categories = categories;
  }

  /**
   * Limit the states the access controls must have.
   */
  public List<AccessControlState> getStates() {
    return states;
  }

  public void setStates(List<AccessControlState> states) {
    this.states = states;
  }

  /**
   * To only filter external or internal access controls.
   */
  public Boolean getExternal() {
    return external;
  }

  public void setExternal(Boolean external) {
    this.external = external;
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
   * Limit to access controls in the given data source.
   */
  public String getDataSource() {
    return dataSource;
  }

  public void setDataSource(String dataSource) {
    this.dataSource = dataSource;
  }

  public Boolean getCanEditWho() {
    return canEditWho;
  }

  public void setCanEditWho(Boolean canEditWho) {
    this.canEditWho = canEditWho;
  }

  public Boolean getCanEditWhat() {
    return canEditWhat;
  }

  public void setCanEditWhat(Boolean canEditWhat) {
    this.canEditWhat = canEditWhat;
  }

  /**
   * If true, also the access controls where the user is part of a promise (but not granted) are returned.
   */
  public Boolean getUserPartOfPromise() {
    return userPartOfPromise;
  }

  public void setUserPartOfPromise(Boolean userPartOfPromise) {
    this.userPartOfPromise = userPartOfPromise;
  }

  @Override
  public String toString() {
    return "AccessControlForUserFilterInput{actions='" + actions + "', categories='" + categories + "', states='" + states + "', external='" + external + "', search='" + search + "', dataSource='" + dataSource + "', canEditWho='" + canEditWho + "', canEditWhat='" + canEditWhat + "', userPartOfPromise='" + userPartOfPromise + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlForUserFilterInput that = (AccessControlForUserFilterInput) o;
    return Objects.equals(actions, that.actions) &&
        Objects.equals(categories, that.categories) &&
        Objects.equals(states, that.states) &&
        Objects.equals(external, that.external) &&
        Objects.equals(search, that.search) &&
        Objects.equals(dataSource, that.dataSource) &&
        Objects.equals(canEditWho, that.canEditWho) &&
        Objects.equals(canEditWhat, that.canEditWhat) &&
        Objects.equals(userPartOfPromise, that.userPartOfPromise);
  }

  @Override
  public int hashCode() {
    return Objects.hash(actions, categories, states, external, search, dataSource, canEditWho, canEditWhat, userPartOfPromise);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Limit the actions the access controls must have.
     */
    private List<AccessControlAction> actions;

    /**
     * Limit the access controls to grants in one of the given categories.
     */
    private List<String> categories;

    /**
     * Limit the states the access controls must have.
     */
    private List<AccessControlState> states;

    /**
     * To only filter external or internal access controls.
     */
    private Boolean external;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * Limit to access controls in the given data source.
     */
    private String dataSource;

    private Boolean canEditWho;

    private Boolean canEditWhat;

    /**
     * If true, also the access controls where the user is part of a promise (but not granted) are returned.
     */
    private Boolean userPartOfPromise;

    public AccessControlForUserFilterInput build() {
      AccessControlForUserFilterInput result = new AccessControlForUserFilterInput();
      result.actions = this.actions;
      result.categories = this.categories;
      result.states = this.states;
      result.external = this.external;
      result.search = this.search;
      result.dataSource = this.dataSource;
      result.canEditWho = this.canEditWho;
      result.canEditWhat = this.canEditWhat;
      result.userPartOfPromise = this.userPartOfPromise;
      return result;
    }

    /**
     * Limit the actions the access controls must have.
     */
    public Builder actions(List<AccessControlAction> actions) {
      this.actions = actions;
      return this;
    }

    /**
     * Limit the access controls to grants in one of the given categories.
     */
    public Builder categories(List<String> categories) {
      this.categories = categories;
      return this;
    }

    /**
     * Limit the states the access controls must have.
     */
    public Builder states(List<AccessControlState> states) {
      this.states = states;
      return this;
    }

    /**
     * To only filter external or internal access controls.
     */
    public Builder external(Boolean external) {
      this.external = external;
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
     * Limit to access controls in the given data source.
     */
    public Builder dataSource(String dataSource) {
      this.dataSource = dataSource;
      return this;
    }

    public Builder canEditWho(Boolean canEditWho) {
      this.canEditWho = canEditWho;
      return this;
    }

    public Builder canEditWhat(Boolean canEditWhat) {
      this.canEditWhat = canEditWhat;
      return this;
    }

    /**
     * If true, also the access controls where the user is part of a promise (but not granted) are returned.
     */
    public Builder userPartOfPromise(Boolean userPartOfPromise) {
      this.userPartOfPromise = userPartOfPromise;
      return this;
    }
  }
}
