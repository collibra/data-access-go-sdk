package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Input object to specify which WHO items are allowed for a grant category.
 */
@Generated
public class GrantCategoryAllowedWhoItemsInput {
  /**
   * If true, users are allowed in the WHO list of the access control.
   */
  private boolean user;

  /**
   * If true, groups are allowed in the WHO list of the access control.
   */
  private boolean group;

  /**
   * If true, other access controls from any category are allowed in the WHO list of the access control.
   */
  private boolean inheritance;

  /**
   * If true, other access controls from the same category are allowed in the WHO list of the access control.
   */
  private boolean self;

  /**
   * Access controls from the given categories are allowed in the WHO list of the access control.
   */
  private List<String> categories;

  public GrantCategoryAllowedWhoItemsInput() {
  }

  public GrantCategoryAllowedWhoItemsInput(boolean user, boolean group, boolean inheritance,
      boolean self, List<String> categories) {
    this.user = user;
    this.group = group;
    this.inheritance = inheritance;
    this.self = self;
    this.categories = categories;
  }

  /**
   * If true, users are allowed in the WHO list of the access control.
   */
  public boolean getUser() {
    return user;
  }

  public void setUser(boolean user) {
    this.user = user;
  }

  /**
   * If true, groups are allowed in the WHO list of the access control.
   */
  public boolean getGroup() {
    return group;
  }

  public void setGroup(boolean group) {
    this.group = group;
  }

  /**
   * If true, other access controls from any category are allowed in the WHO list of the access control.
   */
  public boolean getInheritance() {
    return inheritance;
  }

  public void setInheritance(boolean inheritance) {
    this.inheritance = inheritance;
  }

  /**
   * If true, other access controls from the same category are allowed in the WHO list of the access control.
   */
  public boolean getSelf() {
    return self;
  }

  public void setSelf(boolean self) {
    this.self = self;
  }

  /**
   * Access controls from the given categories are allowed in the WHO list of the access control.
   */
  public List<String> getCategories() {
    return categories;
  }

  public void setCategories(List<String> categories) {
    this.categories = categories;
  }

  @Override
  public String toString() {
    return "GrantCategoryAllowedWhoItemsInput{user='" + user + "', group='" + group + "', inheritance='" + inheritance + "', self='" + self + "', categories='" + categories + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    GrantCategoryAllowedWhoItemsInput that = (GrantCategoryAllowedWhoItemsInput) o;
    return user == that.user &&
        group == that.group &&
        inheritance == that.inheritance &&
        self == that.self &&
        Objects.equals(categories, that.categories);
  }

  @Override
  public int hashCode() {
    return Objects.hash(user, group, inheritance, self, categories);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * If true, users are allowed in the WHO list of the access control.
     */
    private boolean user;

    /**
     * If true, groups are allowed in the WHO list of the access control.
     */
    private boolean group;

    /**
     * If true, other access controls from any category are allowed in the WHO list of the access control.
     */
    private boolean inheritance;

    /**
     * If true, other access controls from the same category are allowed in the WHO list of the access control.
     */
    private boolean self;

    /**
     * Access controls from the given categories are allowed in the WHO list of the access control.
     */
    private List<String> categories;

    public GrantCategoryAllowedWhoItemsInput build() {
      GrantCategoryAllowedWhoItemsInput result = new GrantCategoryAllowedWhoItemsInput();
      result.user = this.user;
      result.group = this.group;
      result.inheritance = this.inheritance;
      result.self = this.self;
      result.categories = this.categories;
      return result;
    }

    /**
     * If true, users are allowed in the WHO list of the access control.
     */
    public Builder user(boolean user) {
      this.user = user;
      return this;
    }

    /**
     * If true, groups are allowed in the WHO list of the access control.
     */
    public Builder group(boolean group) {
      this.group = group;
      return this;
    }

    /**
     * If true, other access controls from any category are allowed in the WHO list of the access control.
     */
    public Builder inheritance(boolean inheritance) {
      this.inheritance = inheritance;
      return this;
    }

    /**
     * If true, other access controls from the same category are allowed in the WHO list of the access control.
     */
    public Builder self(boolean self) {
      this.self = self;
      return this;
    }

    /**
     * Access controls from the given categories are allowed in the WHO list of the access control.
     */
    public Builder categories(List<String> categories) {
      this.categories = categories;
      return this;
    }
  }
}
