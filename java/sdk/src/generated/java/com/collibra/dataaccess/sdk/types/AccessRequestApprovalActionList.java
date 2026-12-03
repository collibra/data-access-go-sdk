package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * A wrapper around a list of [AccessRequestApprovalAction]({{Types.AccessRequestApprovalAction}}) so the result can participate in a union with error types.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class AccessRequestApprovalActionList implements AccessRequestApprovalActionListResult {
  private List<AccessRequestApprovalAction> actions;

  public AccessRequestApprovalActionList() {
  }

  public AccessRequestApprovalActionList(List<AccessRequestApprovalAction> actions) {
    this.actions = actions;
  }

  public List<AccessRequestApprovalAction> getActions() {
    return actions;
  }

  public void setActions(List<AccessRequestApprovalAction> actions) {
    this.actions = actions;
  }

  @Override
  public String toString() {
    return "AccessRequestApprovalActionList{actions='" + actions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestApprovalActionList that = (AccessRequestApprovalActionList) o;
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
    private List<AccessRequestApprovalAction> actions;

    public AccessRequestApprovalActionList build() {
      AccessRequestApprovalActionList result = new AccessRequestApprovalActionList();
      result.actions = this.actions;
      return result;
    }

    public Builder actions(List<AccessRequestApprovalAction> actions) {
      this.actions = actions;
      return this;
    }
  }
}
