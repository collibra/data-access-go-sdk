package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ReviewScheduleAccessControlTypes {
  /**
   * The access control action to include in the review (Grant, Mask, Filter, or Group).
   */
  private AccessControlAction action;

  /**
   * For Grant actions, the grant category to scope to. Resolved from grantCategoryId.
   */
  private GrantCategory grantCategory;

  public ReviewScheduleAccessControlTypes() {
  }

  public ReviewScheduleAccessControlTypes(AccessControlAction action, GrantCategory grantCategory) {
    this.action = action;
    this.grantCategory = grantCategory;
  }

  /**
   * The access control action to include in the review (Grant, Mask, Filter, or Group).
   */
  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  /**
   * For Grant actions, the grant category to scope to. Resolved from grantCategoryId.
   */
  public GrantCategory getGrantCategory() {
    return grantCategory;
  }

  public void setGrantCategory(GrantCategory grantCategory) {
    this.grantCategory = grantCategory;
  }

  @Override
  public String toString() {
    return "ReviewScheduleAccessControlTypes{action='" + action + "', grantCategory='" + grantCategory + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ReviewScheduleAccessControlTypes that = (ReviewScheduleAccessControlTypes) o;
    return Objects.equals(action, that.action) &&
        Objects.equals(grantCategory, that.grantCategory);
  }

  @Override
  public int hashCode() {
    return Objects.hash(action, grantCategory);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The access control action to include in the review (Grant, Mask, Filter, or Group).
     */
    private AccessControlAction action;

    /**
     * For Grant actions, the grant category to scope to. Resolved from grantCategoryId.
     */
    private GrantCategory grantCategory;

    public ReviewScheduleAccessControlTypes build() {
      ReviewScheduleAccessControlTypes result = new ReviewScheduleAccessControlTypes();
      result.action = this.action;
      result.grantCategory = this.grantCategory;
      return result;
    }

    /**
     * The access control action to include in the review (Grant, Mask, Filter, or Group).
     */
    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    /**
     * For Grant actions, the grant category to scope to. Resolved from grantCategoryId.
     */
    public Builder grantCategory(GrantCategory grantCategory) {
      this.grantCategory = grantCategory;
      return this;
    }
  }
}
