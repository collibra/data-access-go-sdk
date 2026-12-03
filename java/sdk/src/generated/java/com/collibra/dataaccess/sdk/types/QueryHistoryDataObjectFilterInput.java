package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

@Generated
public class QueryHistoryDataObjectFilterInput {
  /**
   * Accessed objects with any of these actions.
   */
  private List<ActionType> actions;

  public QueryHistoryDataObjectFilterInput() {
  }

  public QueryHistoryDataObjectFilterInput(List<ActionType> actions) {
    this.actions = actions;
  }

  /**
   * Accessed objects with any of these actions.
   */
  public List<ActionType> getActions() {
    return actions;
  }

  public void setActions(List<ActionType> actions) {
    this.actions = actions;
  }

  @Override
  public String toString() {
    return "QueryHistoryDataObjectFilterInput{actions='" + actions + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    QueryHistoryDataObjectFilterInput that = (QueryHistoryDataObjectFilterInput) o;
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
     * Accessed objects with any of these actions.
     */
    private List<ActionType> actions;

    public QueryHistoryDataObjectFilterInput build() {
      QueryHistoryDataObjectFilterInput result = new QueryHistoryDataObjectFilterInput();
      result.actions = this.actions;
      return result;
    }

    /**
     * Accessed objects with any of these actions.
     */
    public Builder actions(List<ActionType> actions) {
      this.actions = actions;
      return this;
    }
  }
}
