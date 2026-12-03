package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Filter options for the access-control beneficiary list of an access request.
 */
@Generated
public class AccessRequestAccessControlListFilterInput {
  /**
   * Only return beneficiaries whose access control has one of these actions (e.g. pass `Group` to get only groups). When omitted, all access-control beneficiaries including groups are returned.
   */
  private List<AccessControlAction> actions;

  public AccessRequestAccessControlListFilterInput() {
  }

  public AccessRequestAccessControlListFilterInput(List<AccessControlAction> actions) {
    this.actions = actions;
  }

  /**
   * Only return beneficiaries whose access control has one of these actions (e.g. pass `Group` to get only groups). When omitted, all access-control beneficiaries including groups are returned.
   */
  public List<AccessControlAction> getActions() {
    return actions;
  }

  public void setActions(List<AccessControlAction> actions) {
    this.actions = actions;
  }

  @Override
  public String toString() {
    return "AccessRequestAccessControlListFilterInput{actions='" + actions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestAccessControlListFilterInput that = (AccessRequestAccessControlListFilterInput) o;
    return Objects.equals(actions, that.actions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(actions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Only return beneficiaries whose access control has one of these actions (e.g. pass `Group` to get only groups). When omitted, all access-control beneficiaries including groups are returned.
     */
    private List<AccessControlAction> actions;

    public AccessRequestAccessControlListFilterInput build() {
      AccessRequestAccessControlListFilterInput result = new AccessRequestAccessControlListFilterInput();
      result.actions = this.actions;
      return result;
    }

    /**
     * Only return beneficiaries whose access control has one of these actions (e.g. pass `Group` to get only groups). When omitted, all access-control beneficiaries including groups are returned.
     */
    public Builder actions(List<AccessControlAction> actions) {
      this.actions = actions;
      return this;
    }
  }
}
