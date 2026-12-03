package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.List;
import java.util.Objects;

/**
 * Defines the filter options for listing access requests.
 */
@Generated
public class AccessRequestFilterInput {
  /**
   * The search string to use (will do a case-insensitive 'contains')
   */
  private String search;

  /**
   * The data source that is involved in the access request.
   */
  private String datasource;

  /**
   * Filter on the user that created the access request.
   */
  private String createdBy;

  /**
   * Filter on the states of access request.
   */
  private List<AccessRequestStatus> states;

  /**
   * Filter on the outcomes of the access request.
   */
  private List<AccessRequestOutcome> outcomes;

  /**
   * Filter on the beneficiaries for the access request.
   */
  private List<String> who;

  /**
   * Filter on the assignees for the access request.
   */
  private List<String> assignees;

  /**
   * Filter on the workflow instance that owns the access request.
   */
  private String workflowInstanceId;

  /**
   * Only return access requests that request access to this access control (it is one of their WHAT items).
   */
  private String requestedAccessControl;

  public AccessRequestFilterInput() {
  }

  public AccessRequestFilterInput(String search, String datasource, String createdBy,
      List<AccessRequestStatus> states, List<AccessRequestOutcome> outcomes, List<String> who,
      List<String> assignees, String workflowInstanceId, String requestedAccessControl) {
    this.search = search;
    this.datasource = datasource;
    this.createdBy = createdBy;
    this.states = states;
    this.outcomes = outcomes;
    this.who = who;
    this.assignees = assignees;
    this.workflowInstanceId = workflowInstanceId;
    this.requestedAccessControl = requestedAccessControl;
  }

  /**
   * The search string to use (will do a case-insensitive 'contains')
   */
  public String getSearch() {
    return search;
  }

  public void setSearch(String search) {
    this.search = search;
  }

  /**
   * The data source that is involved in the access request.
   */
  public String getDatasource() {
    return datasource;
  }

  public void setDatasource(String datasource) {
    this.datasource = datasource;
  }

  /**
   * Filter on the user that created the access request.
   */
  public String getCreatedBy() {
    return createdBy;
  }

  public void setCreatedBy(String createdBy) {
    this.createdBy = createdBy;
  }

  /**
   * Filter on the states of access request.
   */
  public List<AccessRequestStatus> getStates() {
    return states;
  }

  public void setStates(List<AccessRequestStatus> states) {
    this.states = states;
  }

  /**
   * Filter on the outcomes of the access request.
   */
  public List<AccessRequestOutcome> getOutcomes() {
    return outcomes;
  }

  public void setOutcomes(List<AccessRequestOutcome> outcomes) {
    this.outcomes = outcomes;
  }

  /**
   * Filter on the beneficiaries for the access request.
   */
  public List<String> getWho() {
    return who;
  }

  public void setWho(List<String> who) {
    this.who = who;
  }

  /**
   * Filter on the assignees for the access request.
   */
  public List<String> getAssignees() {
    return assignees;
  }

  public void setAssignees(List<String> assignees) {
    this.assignees = assignees;
  }

  /**
   * Filter on the workflow instance that owns the access request.
   */
  public String getWorkflowInstanceId() {
    return workflowInstanceId;
  }

  public void setWorkflowInstanceId(String workflowInstanceId) {
    this.workflowInstanceId = workflowInstanceId;
  }

  /**
   * Only return access requests that request access to this access control (it is one of their WHAT items).
   */
  public String getRequestedAccessControl() {
    return requestedAccessControl;
  }

  public void setRequestedAccessControl(String requestedAccessControl) {
    this.requestedAccessControl = requestedAccessControl;
  }

  @Override
  public String toString() {
    return "AccessRequestFilterInput{search='" + search + "', datasource='" + datasource + "', createdBy='" + createdBy + "', states='" + states + "', outcomes='" + outcomes + "', who='" + who + "', assignees='" + assignees + "', workflowInstanceId='" + workflowInstanceId + "', requestedAccessControl='" + requestedAccessControl + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    AccessRequestFilterInput that = (AccessRequestFilterInput) o;
    return Objects.equals(search, that.search) &&
        Objects.equals(datasource, that.datasource) &&
        Objects.equals(createdBy, that.createdBy) &&
        Objects.equals(states, that.states) &&
        Objects.equals(outcomes, that.outcomes) &&
        Objects.equals(who, that.who) &&
        Objects.equals(assignees, that.assignees) &&
        Objects.equals(workflowInstanceId, that.workflowInstanceId) &&
        Objects.equals(requestedAccessControl, that.requestedAccessControl);
  }

  @Override
  public int hashCode() {
    return Objects.hash(search, datasource, createdBy, states, outcomes, who, assignees, workflowInstanceId, requestedAccessControl);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    /**
     * The search string to use (will do a case-insensitive 'contains')
     */
    private String search;

    /**
     * The data source that is involved in the access request.
     */
    private String datasource;

    /**
     * Filter on the user that created the access request.
     */
    private String createdBy;

    /**
     * Filter on the states of access request.
     */
    private List<AccessRequestStatus> states;

    /**
     * Filter on the outcomes of the access request.
     */
    private List<AccessRequestOutcome> outcomes;

    /**
     * Filter on the beneficiaries for the access request.
     */
    private List<String> who;

    /**
     * Filter on the assignees for the access request.
     */
    private List<String> assignees;

    /**
     * Filter on the workflow instance that owns the access request.
     */
    private String workflowInstanceId;

    /**
     * Only return access requests that request access to this access control (it is one of their WHAT items).
     */
    private String requestedAccessControl;

    public AccessRequestFilterInput build() {
      AccessRequestFilterInput result = new AccessRequestFilterInput();
      result.search = this.search;
      result.datasource = this.datasource;
      result.createdBy = this.createdBy;
      result.states = this.states;
      result.outcomes = this.outcomes;
      result.who = this.who;
      result.assignees = this.assignees;
      result.workflowInstanceId = this.workflowInstanceId;
      result.requestedAccessControl = this.requestedAccessControl;
      return result;
    }

    /**
     * The search string to use (will do a case-insensitive 'contains')
     */
    public Builder search(String search) {
      this.search = search;
      return this;
    }

    /**
     * The data source that is involved in the access request.
     */
    public Builder datasource(String datasource) {
      this.datasource = datasource;
      return this;
    }

    /**
     * Filter on the user that created the access request.
     */
    public Builder createdBy(String createdBy) {
      this.createdBy = createdBy;
      return this;
    }

    /**
     * Filter on the states of access request.
     */
    public Builder states(List<AccessRequestStatus> states) {
      this.states = states;
      return this;
    }

    /**
     * Filter on the outcomes of the access request.
     */
    public Builder outcomes(List<AccessRequestOutcome> outcomes) {
      this.outcomes = outcomes;
      return this;
    }

    /**
     * Filter on the beneficiaries for the access request.
     */
    public Builder who(List<String> who) {
      this.who = who;
      return this;
    }

    /**
     * Filter on the assignees for the access request.
     */
    public Builder assignees(List<String> assignees) {
      this.assignees = assignees;
      return this;
    }

    /**
     * Filter on the workflow instance that owns the access request.
     */
    public Builder workflowInstanceId(String workflowInstanceId) {
      this.workflowInstanceId = workflowInstanceId;
      return this;
    }

    /**
     * Only return access requests that request access to this access control (it is one of their WHAT items).
     */
    public Builder requestedAccessControl(String requestedAccessControl) {
      this.requestedAccessControl = requestedAccessControl;
      return this;
    }
  }
}
