package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class ReviewScheduleTypeInput {
  /**
   * The access control action (Grant, Mask, Filter, or Group).
   */
  private AccessControlAction action;

  /**
   * Required when action is Grant — the grant category ID to scope to. Must not be set for Mask, Filter, or Group.
   */
  private String grantCategoryId;

  public ReviewScheduleTypeInput() {
  }

  public ReviewScheduleTypeInput(AccessControlAction action, String grantCategoryId) {
    this.action = action;
    this.grantCategoryId = grantCategoryId;
  }

  /**
   * The access control action (Grant, Mask, Filter, or Group).
   */
  public AccessControlAction getAction() {
    return action;
  }

  public void setAction(AccessControlAction action) {
    this.action = action;
  }

  /**
   * Required when action is Grant — the grant category ID to scope to. Must not be set for Mask, Filter, or Group.
   */
  public String getGrantCategoryId() {
    return grantCategoryId;
  }

  public void setGrantCategoryId(String grantCategoryId) {
    this.grantCategoryId = grantCategoryId;
  }

  @Override
  public String toString() {
    return "ReviewScheduleTypeInput{action='" + action + "', grantCategoryId='" + grantCategoryId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ReviewScheduleTypeInput that = (ReviewScheduleTypeInput) o;
    return Objects.equals(action, that.action) &&
        Objects.equals(grantCategoryId, that.grantCategoryId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(action, grantCategoryId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The access control action (Grant, Mask, Filter, or Group).
     */
    private AccessControlAction action;

    /**
     * Required when action is Grant — the grant category ID to scope to. Must not be set for Mask, Filter, or Group.
     */
    private String grantCategoryId;

    public ReviewScheduleTypeInput build() {
      ReviewScheduleTypeInput result = new ReviewScheduleTypeInput();
      result.action = this.action;
      result.grantCategoryId = this.grantCategoryId;
      return result;
    }

    /**
     * The access control action (Grant, Mask, Filter, or Group).
     */
    public Builder action(AccessControlAction action) {
      this.action = action;
      return this;
    }

    /**
     * Required when action is Grant — the grant category ID to scope to. Must not be set for Mask, Filter, or Group.
     */
    public Builder grantCategoryId(String grantCategoryId) {
      this.grantCategoryId = grantCategoryId;
      return this;
    }
  }
}
