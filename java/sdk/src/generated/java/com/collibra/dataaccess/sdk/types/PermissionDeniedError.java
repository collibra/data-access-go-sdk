package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Error when permission to the requested resource is denied.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class PermissionDeniedError implements AccessControlConnectionResult,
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
    AccessPermissionsResult,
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
    DataSourceLinkedEdgeSiteInfoResult,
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
    DeleteTagSynchronizationRuleResult,
    DirectAccessResult,
    EdgeConnectionResult,
    EdgeConnectorMetadataResult,
    EdgeSiteInfoResult,
    EdgeSiteUpdateResult,
    EndOfTargetsSyncResult,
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

  public PermissionDeniedError() {
  }

  public PermissionDeniedError(String message) {
    this.message = message;
  }

  public String getMessage() {
    return message;
  }

  public void setMessage(String message) {
    this.message = message;
  }

  @Override
  public String toString() {
    return "PermissionDeniedError{message='" + message + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    PermissionDeniedError that = (PermissionDeniedError) o;
    return Objects.equals(message, that.message);
  }

  @Override
  public int hashCode() {
    return Objects.hash(message);
  }

  public static Builder newBuilder() {
    return new Builder();
  }

  @Generated
  public static class Builder {
    private String message;

    public PermissionDeniedError build() {
      PermissionDeniedError result = new PermissionDeniedError();
      result.message = this.message;
      return result;
    }

    public Builder message(String message) {
      this.message = message;
      return this;
    }
  }
}
