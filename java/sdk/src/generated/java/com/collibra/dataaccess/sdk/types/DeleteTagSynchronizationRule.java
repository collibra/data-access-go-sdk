package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * The result of deleting a tag synchronization rule.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class DeleteTagSynchronizationRule implements DeleteTagSynchronizationRuleResult {
  /**
   * Whether the rule was successfully deleted.
   */
  private boolean success;

  public DeleteTagSynchronizationRule() {
  }

  public DeleteTagSynchronizationRule(boolean success) {
    this.success = success;
  }

  /**
   * Whether the rule was successfully deleted.
   */
  public boolean getSuccess() {
    return success;
  }

  public void setSuccess(boolean success) {
    this.success = success;
  }

  @Override
  public String toString() {
    return "DeleteTagSynchronizationRule{success='" + success + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    DeleteTagSynchronizationRule that = (DeleteTagSynchronizationRule) o;
    return success == that.success;
  }

  @Override
  public int hashCode() {
    return Objects.hash(success);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * Whether the rule was successfully deleted.
     */
    private boolean success;

    public DeleteTagSynchronizationRule build() {
      DeleteTagSynchronizationRule result = new DeleteTagSynchronizationRule();
      result.success = this.success;
      return result;
    }

    /**
     * Whether the rule was successfully deleted.
     */
    public Builder success(boolean success) {
      this.success = success;
      return this;
    }
  }
}
