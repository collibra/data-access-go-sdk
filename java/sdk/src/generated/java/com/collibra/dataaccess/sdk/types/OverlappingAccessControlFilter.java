package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Filter for the overlappingAccessControls field.
 */
@Generated
public class OverlappingAccessControlFilter {
  /**
   * Only return overlapping access controls with one of these actions (e.g. `Mask`, `Filter` or `Share`). At least one action is required.
   */
  private List<AccessControlAction> actions;

  public OverlappingAccessControlFilter() {
  }

  public OverlappingAccessControlFilter(List<AccessControlAction> actions) {
    this.actions = actions;
  }

  /**
   * Only return overlapping access controls with one of these actions (e.g. `Mask`, `Filter` or `Share`). At least one action is required.
   */
  public List<AccessControlAction> getActions() {
    return actions;
  }

  public void setActions(List<AccessControlAction> actions) {
    this.actions = actions;
  }

  @Override
  public String toString() {
    return "OverlappingAccessControlFilter{actions='" + actions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    OverlappingAccessControlFilter that = (OverlappingAccessControlFilter) o;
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
     * Only return overlapping access controls with one of these actions (e.g. `Mask`, `Filter` or `Share`). At least one action is required.
     */
    private List<AccessControlAction> actions;

    public OverlappingAccessControlFilter build() {
      OverlappingAccessControlFilter result = new OverlappingAccessControlFilter();
      result.actions = this.actions;
      return result;
    }

    /**
     * Only return overlapping access controls with one of these actions (e.g. `Mask`, `Filter` or `Share`). At least one action is required.
     */
    public Builder actions(List<AccessControlAction> actions) {
      this.actions = actions;
      return this;
    }
  }
}
