package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.lang.Object;
import java.lang.Override;
import java.lang.String;
import java.util.Objects;

/**
 * Error when the user is requesting a resource that does not exist.
 */
@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NONE
)
public class NotFoundError implements AccessControlConnectionResult,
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
    AccessWhoItemItem,
    AccountConnectionResult,
    AssetTypeLinkConfigurationResult,
    AttestationConnectionResult,
    AttestationResult,
    AuditDiffLogConnectionResult,
    AuditDiffLogResult,
    AuditRoleAssignmentTo,
    CatalogAssetRelationsPageResult,
    CatalogAssetResult,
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
    EdgeSiteInfoResult,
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
    NextHopToDataObjectResult,
    NextHopToUserResult,
    OAuthAuthorizationResult,
    OAuthCredentialResult,
    PromiseDetailsConnectionResult,
    PromiseDetailsResult,
    QueryHistoryStatementResult,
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

  public NotFoundError() {
  }

  public NotFoundError(String message, String id) {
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
    return "NotFoundError{message='" + message + "', id='" + id + "'}";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    NotFoundError that = (NotFoundError) o;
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

    public NotFoundError build() {
      NotFoundError result = new NotFoundError();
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
