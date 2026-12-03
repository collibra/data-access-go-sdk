package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class DataObjectTypeActionInput {
  /**
   * The action that is defined
   */
  private String action;

  /**
   * The corresponding global actions
   */
  private List<String> globalActions;

  public DataObjectTypeActionInput() {
  }

  public DataObjectTypeActionInput(String action, List<String> globalActions) {
    this.action = action;
    this.globalActions = globalActions;
  }

  /**
   * The action that is defined
   */
  public String getAction() {
    return action;
  }

  public void setAction(String action) {
    this.action = action;
  }

  /**
   * The corresponding global actions
   */
  public List<String> getGlobalActions() {
    return globalActions;
  }

  public void setGlobalActions(List<String> globalActions) {
    this.globalActions = globalActions;
  }

  @Override
  public String toString() {
    return "DataObjectTypeActionInput{action='" + action + "', globalActions='" + globalActions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DataObjectTypeActionInput that = (DataObjectTypeActionInput) o;
    return Objects.equals(action, that.action) &&
        Objects.equals(globalActions, that.globalActions);
  }

  @Override
  public int hashCode() {
    return Objects.hash(action, globalActions);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The action that is defined
     */
    private String action;

    /**
     * The corresponding global actions
     */
    private List<String> globalActions;

    public DataObjectTypeActionInput build() {
      DataObjectTypeActionInput result = new DataObjectTypeActionInput();
      result.action = this.action;
      result.globalActions = this.globalActions;
      return result;
    }

    /**
     * The action that is defined
     */
    public Builder action(String action) {
      this.action = action;
      return this;
    }

    /**
     * The corresponding global actions
     */
    public Builder globalActions(List<String> globalActions) {
      this.globalActions = globalActions;
      return this;
    }
  }
}
