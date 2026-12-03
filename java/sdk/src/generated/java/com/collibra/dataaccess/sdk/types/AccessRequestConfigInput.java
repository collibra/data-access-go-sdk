package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessRequestConfigInput {
  private Boolean hideRequestAccessButtons;

  private Boolean canRequestAccessOnDataObjects;

  /**
   * Whether the Request Access action is hidden on assets linked to a role, so they keep the Add to Data Basket action. Leave unset to keep the current value.
   */
  private Boolean hideRequestAccessActionOnAssets;

  /**
   * The ID of the custom approval workflow. Leave unset to keep the current value, or pass an empty string to clear it.
   */
  private String customWorkflowId;

  public AccessRequestConfigInput() {
  }

  public AccessRequestConfigInput(Boolean hideRequestAccessButtons,
      Boolean canRequestAccessOnDataObjects, Boolean hideRequestAccessActionOnAssets,
      String customWorkflowId) {
    this.hideRequestAccessButtons = hideRequestAccessButtons;
    this.canRequestAccessOnDataObjects = canRequestAccessOnDataObjects;
    this.hideRequestAccessActionOnAssets = hideRequestAccessActionOnAssets;
    this.customWorkflowId = customWorkflowId;
  }

  public Boolean getHideRequestAccessButtons() {
    return hideRequestAccessButtons;
  }

  public void setHideRequestAccessButtons(Boolean hideRequestAccessButtons) {
    this.hideRequestAccessButtons = hideRequestAccessButtons;
  }

  public Boolean getCanRequestAccessOnDataObjects() {
    return canRequestAccessOnDataObjects;
  }

  public void setCanRequestAccessOnDataObjects(Boolean canRequestAccessOnDataObjects) {
    this.canRequestAccessOnDataObjects = canRequestAccessOnDataObjects;
  }

  /**
   * Whether the Request Access action is hidden on assets linked to a role, so they keep the Add to Data Basket action. Leave unset to keep the current value.
   */
  public Boolean getHideRequestAccessActionOnAssets() {
    return hideRequestAccessActionOnAssets;
  }

  public void setHideRequestAccessActionOnAssets(Boolean hideRequestAccessActionOnAssets) {
    this.hideRequestAccessActionOnAssets = hideRequestAccessActionOnAssets;
  }

  /**
   * The ID of the custom approval workflow. Leave unset to keep the current value, or pass an empty string to clear it.
   */
  public String getCustomWorkflowId() {
    return customWorkflowId;
  }

  public void setCustomWorkflowId(String customWorkflowId) {
    this.customWorkflowId = customWorkflowId;
  }

  @Override
  public String toString() {
    return "AccessRequestConfigInput{hideRequestAccessButtons='" + hideRequestAccessButtons + "', canRequestAccessOnDataObjects='" + canRequestAccessOnDataObjects + "', hideRequestAccessActionOnAssets='" + hideRequestAccessActionOnAssets + "', customWorkflowId='" + customWorkflowId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestConfigInput that = (AccessRequestConfigInput) o;
    return Objects.equals(hideRequestAccessButtons, that.hideRequestAccessButtons) &&
        Objects.equals(canRequestAccessOnDataObjects, that.canRequestAccessOnDataObjects) &&
        Objects.equals(hideRequestAccessActionOnAssets, that.hideRequestAccessActionOnAssets) &&
        Objects.equals(customWorkflowId, that.customWorkflowId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(hideRequestAccessButtons, canRequestAccessOnDataObjects, hideRequestAccessActionOnAssets, customWorkflowId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private Boolean hideRequestAccessButtons;

    private Boolean canRequestAccessOnDataObjects;

    /**
     * Whether the Request Access action is hidden on assets linked to a role, so they keep the Add to Data Basket action. Leave unset to keep the current value.
     */
    private Boolean hideRequestAccessActionOnAssets;

    /**
     * The ID of the custom approval workflow. Leave unset to keep the current value, or pass an empty string to clear it.
     */
    private String customWorkflowId;

    public AccessRequestConfigInput build() {
      AccessRequestConfigInput result = new AccessRequestConfigInput();
      result.hideRequestAccessButtons = this.hideRequestAccessButtons;
      result.canRequestAccessOnDataObjects = this.canRequestAccessOnDataObjects;
      result.hideRequestAccessActionOnAssets = this.hideRequestAccessActionOnAssets;
      result.customWorkflowId = this.customWorkflowId;
      return result;
    }

    public Builder hideRequestAccessButtons(Boolean hideRequestAccessButtons) {
      this.hideRequestAccessButtons = hideRequestAccessButtons;
      return this;
    }

    public Builder canRequestAccessOnDataObjects(Boolean canRequestAccessOnDataObjects) {
      this.canRequestAccessOnDataObjects = canRequestAccessOnDataObjects;
      return this;
    }

    /**
     * Whether the Request Access action is hidden on assets linked to a role, so they keep the Add to Data Basket action. Leave unset to keep the current value.
     */
    public Builder hideRequestAccessActionOnAssets(Boolean hideRequestAccessActionOnAssets) {
      this.hideRequestAccessActionOnAssets = hideRequestAccessActionOnAssets;
      return this;
    }

    /**
     * The ID of the custom approval workflow. Leave unset to keep the current value, or pass an empty string to clear it.
     */
    public Builder customWorkflowId(String customWorkflowId) {
      this.customWorkflowId = customWorkflowId;
      return this;
    }
  }
}
