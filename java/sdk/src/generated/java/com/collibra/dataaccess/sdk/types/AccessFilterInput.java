package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * For filtering access elements. When using multiple filter options, all these options need to apply to return the item.
 */
@Generated
public class AccessFilterInput {
  /**
   * The actions the access controls should have.
   */
  private List<AccessControlAction> actions;

  /**
   * The grant categories the access control should be in.
   */
  private List<String> categories;

  /**
   * The states the access controls should be in.
   */
  private List<AccessControlState> states;

  /**
   * The search string to use (will do a case-insensitive 'contains').
   */
  private String search;

  /**
   * The access control must have any of the given owners (by user ID).
   */
  private List<String> owners;

  /**
   * Filter by which tags the access control needs to have.
   */
  private List<TagFilter> hasTags;

  public AccessFilterInput() {
  }

  public AccessFilterInput(List<AccessControlAction> actions, List<String> categories,
      List<AccessControlState> states, String search, List<String> owners,
      List<TagFilter> hasTags) {
    this.actions = actions;
    this.categories = categories;
    this.states = states;
    this.search = search;
    this.owners = owners;
    this.hasTags = hasTags;
  }

  /**
   * The actions the access controls should have.
   */
  public List<AccessControlAction> getActions() {
    return actions;
  }

  public void setActions(List<AccessControlAction> actions) {
    this.actions = actions;
  }

  /**
   * The grant categories the access control should be in.
   */
  public List<String> getCategories() {
    return categories;
  }

  public void setCategories(List<String> categories) {
    this.categories = categories;
  }

  /**
   * The states the access controls should be in.
   */
  public List<AccessControlState> getStates() {
    return states;
  }

  public void setStates(List<AccessControlState> states) {
    this.states = states;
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
   * The access control must have any of the given owners (by user ID).
   */
  public List<String> getOwners() {
    return owners;
  }

  public void setOwners(List<String> owners) {
    this.owners = owners;
  }

  /**
   * Filter by which tags the access control needs to have.
   */
  public List<TagFilter> getHasTags() {
    return hasTags;
  }

  public void setHasTags(List<TagFilter> hasTags) {
    this.hasTags = hasTags;
  }

  @Override
  public String toString() {
    return "AccessFilterInput{actions='" + actions + "', categories='" + categories + "', states='" + states + "', search='" + search + "', owners='" + owners + "', hasTags='" + hasTags + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessFilterInput that = (AccessFilterInput) o;
    return Objects.equals(actions, that.actions) &&
        Objects.equals(categories, that.categories) &&
        Objects.equals(states, that.states) &&
        Objects.equals(search, that.search) &&
        Objects.equals(owners, that.owners) &&
        Objects.equals(hasTags, that.hasTags);
  }

  @Override
  public int hashCode() {
    return Objects.hash(actions, categories, states, search, owners, hasTags);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The actions the access controls should have.
     */
    private List<AccessControlAction> actions;

    /**
     * The grant categories the access control should be in.
     */
    private List<String> categories;

    /**
     * The states the access controls should be in.
     */
    private List<AccessControlState> states;

    /**
     * The search string to use (will do a case-insensitive 'contains').
     */
    private String search;

    /**
     * The access control must have any of the given owners (by user ID).
     */
    private List<String> owners;

    /**
     * Filter by which tags the access control needs to have.
     */
    private List<TagFilter> hasTags;

    public AccessFilterInput build() {
      AccessFilterInput result = new AccessFilterInput();
      result.actions = this.actions;
      result.categories = this.categories;
      result.states = this.states;
      result.search = this.search;
      result.owners = this.owners;
      result.hasTags = this.hasTags;
      return result;
    }

    /**
     * The actions the access controls should have.
     */
    public Builder actions(List<AccessControlAction> actions) {
      this.actions = actions;
      return this;
    }

    /**
     * The grant categories the access control should be in.
     */
    public Builder categories(List<String> categories) {
      this.categories = categories;
      return this;
    }

    /**
     * The states the access controls should be in.
     */
    public Builder states(List<AccessControlState> states) {
      this.states = states;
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
     * The access control must have any of the given owners (by user ID).
     */
    public Builder owners(List<String> owners) {
      this.owners = owners;
      return this;
    }

    /**
     * Filter by which tags the access control needs to have.
     */
    public Builder hasTags(List<TagFilter> hasTags) {
      this.hasTags = hasTags;
      return this;
    }
  }
}
