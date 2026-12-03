package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object for filtering the access controls associated with a data object.
 */
@Generated
public class AccessControlForDataObjectFilterInput {
  /**
   * Limit the actions the access controls must have.
   */
  private List<AccessControlAction> actions;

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
   * Determines if we only look at the current data object only or also its descendants and/or ancestors.
   */
  private AccessControlForDataObjectInheritanceDirection includeDataObjectInheritance;

  /**
   * Filter on a specific user that should be a beneficiary of the access control.
   */
  private String userInWho;

  /**
   * Filter on a specific access control that should be a beneficiary of the access control.
   */
  private String accessControlInWho;

  /**
   * Filter on a specific user that should have a promise on the access control.
   */
  private Boolean userPartOfPromise;

  /**
   * Filter on a specific access control that should have a promise on the access control.
   */
  private Boolean accessControlPartOfPromise;

  public AccessControlForDataObjectFilterInput() {
  }

  public AccessControlForDataObjectFilterInput(List<AccessControlAction> actions,
      List<AccessControlState> states, Boolean external, String search,
      AccessControlForDataObjectInheritanceDirection includeDataObjectInheritance, String userInWho,
      String accessControlInWho, Boolean userPartOfPromise, Boolean accessControlPartOfPromise) {
    this.actions = actions;
    this.states = states;
    this.external = external;
    this.search = search;
    this.includeDataObjectInheritance = includeDataObjectInheritance;
    this.userInWho = userInWho;
    this.accessControlInWho = accessControlInWho;
    this.userPartOfPromise = userPartOfPromise;
    this.accessControlPartOfPromise = accessControlPartOfPromise;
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
   * Determines if we only look at the current data object only or also its descendants and/or ancestors.
   */
  public AccessControlForDataObjectInheritanceDirection getIncludeDataObjectInheritance() {
    return includeDataObjectInheritance;
  }

  public void setIncludeDataObjectInheritance(
      AccessControlForDataObjectInheritanceDirection includeDataObjectInheritance) {
    this.includeDataObjectInheritance = includeDataObjectInheritance;
  }

  /**
   * Filter on a specific user that should be a beneficiary of the access control.
   */
  public String getUserInWho() {
    return userInWho;
  }

  public void setUserInWho(String userInWho) {
    this.userInWho = userInWho;
  }

  /**
   * Filter on a specific access control that should be a beneficiary of the access control.
   */
  public String getAccessControlInWho() {
    return accessControlInWho;
  }

  public void setAccessControlInWho(String accessControlInWho) {
    this.accessControlInWho = accessControlInWho;
  }

  /**
   * Filter on a specific user that should have a promise on the access control.
   */
  public Boolean getUserPartOfPromise() {
    return userPartOfPromise;
  }

  public void setUserPartOfPromise(Boolean userPartOfPromise) {
    this.userPartOfPromise = userPartOfPromise;
  }

  /**
   * Filter on a specific access control that should have a promise on the access control.
   */
  public Boolean getAccessControlPartOfPromise() {
    return accessControlPartOfPromise;
  }

  public void setAccessControlPartOfPromise(Boolean accessControlPartOfPromise) {
    this.accessControlPartOfPromise = accessControlPartOfPromise;
  }

  @Override
  public String toString() {
    return "AccessControlForDataObjectFilterInput{actions='" + actions + "', states='" + states + "', external='" + external + "', search='" + search + "', includeDataObjectInheritance='" + includeDataObjectInheritance + "', userInWho='" + userInWho + "', accessControlInWho='" + accessControlInWho + "', userPartOfPromise='" + userPartOfPromise + "', accessControlPartOfPromise='" + accessControlPartOfPromise + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessControlForDataObjectFilterInput that = (AccessControlForDataObjectFilterInput) o;
    return Objects.equals(actions, that.actions) &&
        Objects.equals(states, that.states) &&
        Objects.equals(external, that.external) &&
        Objects.equals(search, that.search) &&
        Objects.equals(includeDataObjectInheritance, that.includeDataObjectInheritance) &&
        Objects.equals(userInWho, that.userInWho) &&
        Objects.equals(accessControlInWho, that.accessControlInWho) &&
        Objects.equals(userPartOfPromise, that.userPartOfPromise) &&
        Objects.equals(accessControlPartOfPromise, that.accessControlPartOfPromise);
  }

  @Override
  public int hashCode() {
    return Objects.hash(actions, states, external, search, includeDataObjectInheritance, userInWho, accessControlInWho, userPartOfPromise, accessControlPartOfPromise);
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
     * Determines if we only look at the current data object only or also its descendants and/or ancestors.
     */
    private AccessControlForDataObjectInheritanceDirection includeDataObjectInheritance;

    /**
     * Filter on a specific user that should be a beneficiary of the access control.
     */
    private String userInWho;

    /**
     * Filter on a specific access control that should be a beneficiary of the access control.
     */
    private String accessControlInWho;

    /**
     * Filter on a specific user that should have a promise on the access control.
     */
    private Boolean userPartOfPromise;

    /**
     * Filter on a specific access control that should have a promise on the access control.
     */
    private Boolean accessControlPartOfPromise;

    public AccessControlForDataObjectFilterInput build() {
      AccessControlForDataObjectFilterInput result = new AccessControlForDataObjectFilterInput();
      result.actions = this.actions;
      result.states = this.states;
      result.external = this.external;
      result.search = this.search;
      result.includeDataObjectInheritance = this.includeDataObjectInheritance;
      result.userInWho = this.userInWho;
      result.accessControlInWho = this.accessControlInWho;
      result.userPartOfPromise = this.userPartOfPromise;
      result.accessControlPartOfPromise = this.accessControlPartOfPromise;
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
     * Determines if we only look at the current data object only or also its descendants and/or ancestors.
     */
    public Builder includeDataObjectInheritance(
        AccessControlForDataObjectInheritanceDirection includeDataObjectInheritance) {
      this.includeDataObjectInheritance = includeDataObjectInheritance;
      return this;
    }

    /**
     * Filter on a specific user that should be a beneficiary of the access control.
     */
    public Builder userInWho(String userInWho) {
      this.userInWho = userInWho;
      return this;
    }

    /**
     * Filter on a specific access control that should be a beneficiary of the access control.
     */
    public Builder accessControlInWho(String accessControlInWho) {
      this.accessControlInWho = accessControlInWho;
      return this;
    }

    /**
     * Filter on a specific user that should have a promise on the access control.
     */
    public Builder userPartOfPromise(Boolean userPartOfPromise) {
      this.userPartOfPromise = userPartOfPromise;
      return this;
    }

    /**
     * Filter on a specific access control that should have a promise on the access control.
     */
    public Builder accessControlPartOfPromise(Boolean accessControlPartOfPromise) {
      this.accessControlPartOfPromise = accessControlPartOfPromise;
      return this;
    }
  }
}
