package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Boolean;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

@Generated
public class AccessRequestConfig {
  private Boolean hideRequestAccessButtons;

  private Boolean canRequestAccessOnDataObjects;

  /**
   * Whether the Request Access action is hidden on assets linked to a role, so they keep the Add to Data Basket action.
   */
  private Boolean hideRequestAccessActionOnAssets;

  private String customWorkflowId;

  public AccessRequestConfig() {
  }

  public AccessRequestConfig(Boolean hideRequestAccessButtons,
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
   * Whether the Request Access action is hidden on assets linked to a role, so they keep the Add to Data Basket action.
   */
  public Boolean getHideRequestAccessActionOnAssets() {
    return hideRequestAccessActionOnAssets;
  }

  public void setHideRequestAccessActionOnAssets(Boolean hideRequestAccessActionOnAssets) {
    this.hideRequestAccessActionOnAssets = hideRequestAccessActionOnAssets;
  }

  public String getCustomWorkflowId() {
    return customWorkflowId;
  }

  public void setCustomWorkflowId(String customWorkflowId) {
    this.customWorkflowId = customWorkflowId;
  }

  @Override
  public String toString() {
    return "AccessRequestConfig{hideRequestAccessButtons='" + hideRequestAccessButtons + "', canRequestAccessOnDataObjects='" + canRequestAccessOnDataObjects + "', hideRequestAccessActionOnAssets='" + hideRequestAccessActionOnAssets + "', customWorkflowId='" + customWorkflowId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestConfig that = (AccessRequestConfig) o;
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
     * Whether the Request Access action is hidden on assets linked to a role, so they keep the Add to Data Basket action.
     */
    private Boolean hideRequestAccessActionOnAssets;

    private String customWorkflowId;

    public AccessRequestConfig build() {
      AccessRequestConfig result = new AccessRequestConfig();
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
     * Whether the Request Access action is hidden on assets linked to a role, so they keep the Add to Data Basket action.
     */
    public Builder hideRequestAccessActionOnAssets(Boolean hideRequestAccessActionOnAssets) {
      this.hideRequestAccessActionOnAssets = hideRequestAccessActionOnAssets;
      return this;
    }

    public Builder customWorkflowId(String customWorkflowId) {
      this.customWorkflowId = customWorkflowId;
      return this;
    }
  }
}
