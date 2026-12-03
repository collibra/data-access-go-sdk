package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Error when some of the input parameters in the request are not valid.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class InvalidInputError implements AccessControlConnectionResult,
    AccessControlFilterDetailConnectionResult,
    AccessControlFilterGroupConnectionResult,
    AccessControlFromAccessRequestResult,
    AccessControlInsightsHistoryResult,
    AccessControlInsightsResultConnectionResult,
    AccessControlMaskDetailConnectionResult,
    AccessControlMatchConnectionResult,
    AccessControlResult,
    AccessControlValidationResult,
    AccessControlWithOptionalAccessRequestsResult,
    AccessGraphResult,
    AccessRequestActionConnectionResult,
    AccessRequestActionResult,
    AccessRequestApprovalActionListResult,
    AccessRequestConnectionResult,
    AccessRequestResult,
    AccessRequestStepResultConnectionResult,
    AccessRequestWhatItemConnectionResult,
    AccessWhatAccessControlItemConnectionResult,
    AccessWhatDataObjectItemConnectionResult,
    AccessWhoItemConnectionResult,
    AccessWhoItemItem,
    AccountConnectionResult,
    AssetTypeLinkConfigurationResult,
    AttestationConnectionResult,
    AttestationResult,
    AuditDiffLogConnectionResult,
    AuditDiffLogResult,
    AuditRoleAssignmentTo,
    CatalogAssetRelationsPageResult,
    CommentConnectionResult,
    CommentResult,
    CommonWhatColumnConnectionResult,
    CountResult,
    CreateDelegatedRoleResult,
    DataObjectAccessibilityInformationConnectionResult,
    DataObjectConnectionResult,
    DataObjectInsightsHistoryResult,
    DataObjectInsightsResultConnectionResult,
    DataObjectResult,
    DataSourceConnectionResult,
    DataSourceResult,
    DataSourceShareConnectionResult,
    DataUsageConnectionResult,
    DeleteAssetTypeLinkConfigurationResult,
    DeleteCommentResult,
    DeleteDataSourceResult,
    DeleteDelegatedRoleResult,
    DeleteGrantCategoryResult,
    DeleteReviewScheduleResult,
    DeleteRoleAssetLinkResult,
    DeleteTagResult,
    DirectAccessResult,
    ExportAccessControlsResult,
    GenerateReviewCycleResult,
    GrantCategoryResult,
    GroupedDataAccessReturnItemConnectionResult,
    GroupedUserAccessReturnItemConnectionResult,
    InactiveAndTotalResult,
    IssueConnectionResult,
    IssueEntity,
    JobConnectionResult,
    JobLogMsgConnectionResult,
    JobResult,
    MetricsHistoryResult,
    OAuthAuthorizationResult,
    OAuthCredentialResult,
    PromiseDetailsConnectionResult,
    PromiseDetailsResult,
    QueryHistoryDataObjectConnectionResult,
    QueryHistoryStatementConnectionResult,
    QueryHistoryStatementResult,
    ResponsibilitySynchronizationConfigResult,
    ReviewScheduleConnectionResult,
    ReviewScheduleResult,
    RoleAssetLinkResult,
    RoleAssignmentConnectionResult,
    RoleAssignmentOn,
    RoleOwnerAssignmentConnectionResult,
    RoleResult,
    SaveAttestationDraftResult,
    SearchResultItemConnectionResult,
    StartExportFlowResult,
    SubmitAttestationResult,
    SubmittedCommandsResult,
    SubtaskReturnResult,
    SyncJobResult,
    TagConnectionResult,
    TagKeyConnectionResult,
    TagResult,
    TagSynchronizationRuleConnectionResult,
    TagSynchronizationRuleResult,
    TagValueConnectionResult,
    TaskConnectionResult,
    UsableAccessItemConnectionResult,
    UsageInsightsCoverageResult,
    UserConnectionResult,
    UserInsightsHistoryResult,
    UserInsightsResultConnectionResult,
    UserResult,
    ValidationReportResult,
    com.collibra.dataaccess.sdk.types.BaseError {
  private String message;

  private String id;

  public InvalidInputError() {
  }

  public InvalidInputError(String message, String id) {
    this.message = message;
    this.id = id;
  }

  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }

  public String getId() {
    return id;
  }

  public void setId(String id) {
    this.id = id;
  }

  @Override
  public String toString() {
    return "InvalidInputError{message='" + message + "', id='" + id + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    InvalidInputError that = (InvalidInputError) o;
    return Objects.equals(message, that.message) &&
        Objects.equals(id, that.id);
  }

  @Override
  public int hashCode() {
    return Objects.hash(message, id);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String message;

    private String id;

    public InvalidInputError build() {
      InvalidInputError result = new InvalidInputError();
      result.message = this.message;
      result.id = this.id;
      return result;
    }

    public Builder message(String message) {
      this.message = message;
      return this;
    }

    public Builder id(String id) {
      this.id = id;
      return this;
    }
  }
}
