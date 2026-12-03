package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Input type for updating an existing access request.
 */
@Generated
public class UpdateAccessRequestInput {
  /**
   * The ID of the access request to update.
   */
  private String accessRequestId;

  /**
   * The workflow instance ID to associate with the access request.
   */
  private String workflowInstanceId;

  public UpdateAccessRequestInput() {
  }

  public UpdateAccessRequestInput(String accessRequestId, String workflowInstanceId) {
    this.accessRequestId = accessRequestId;
    this.workflowInstanceId = workflowInstanceId;
  }

  /**
   * The ID of the access request to update.
   */
  public String getAccessRequestId() {
    return accessRequestId;
  }

  public void setAccessRequestId(String accessRequestId) {
    this.accessRequestId = accessRequestId;
  }

  /**
   * The workflow instance ID to associate with the access request.
   */
  public String getWorkflowInstanceId() {
    return workflowInstanceId;
  }

  public void setWorkflowInstanceId(String workflowInstanceId) {
    this.workflowInstanceId = workflowInstanceId;
  }

  @Override
  public String toString() {
    return "UpdateAccessRequestInput{accessRequestId='" + accessRequestId + "', workflowInstanceId='" + workflowInstanceId + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    UpdateAccessRequestInput that = (UpdateAccessRequestInput) o;
    return Objects.equals(accessRequestId, that.accessRequestId) &&
        Objects.equals(workflowInstanceId, that.workflowInstanceId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(accessRequestId, workflowInstanceId);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The ID of the access request to update.
     */
    private String accessRequestId;

    /**
     * The workflow instance ID to associate with the access request.
     */
    private String workflowInstanceId;

    public UpdateAccessRequestInput build() {
      UpdateAccessRequestInput result = new UpdateAccessRequestInput();
      result.accessRequestId = this.accessRequestId;
      result.workflowInstanceId = this.workflowInstanceId;
      return result;
    }

    /**
     * The ID of the access request to update.
     */
    public Builder accessRequestId(String accessRequestId) {
      this.accessRequestId = accessRequestId;
      return this;
    }

    /**
     * The workflow instance ID to associate with the access request.
     */
    public Builder workflowInstanceId(String workflowInstanceId) {
      this.workflowInstanceId = workflowInstanceId;
      return this;
    }
  }
}
