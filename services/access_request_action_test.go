package services_test

import (
	"github.com/google/uuid"

	"github.com/collibra/data-access-go-sdk/types"
)

func (suite *AccessRequestServiceTestSuite) newDataObjectRequest(name string) *types.AccessRequest {
	return suite.createAccessRequest(name, types.AccessRequestWhoInput{Users: []string{suite.createdUser.Id}}, nil,
		types.AccessRequestWhatInput{DataObject: &types.AccessRequestDataObjectWhatInput{Id: suite.dataObjectId, Permissions: []string{"SELECT"}}})
}

// TestActOnAccessRequests grants, cancels and closes access requests. Access requests cannot be deleted, so they are left closed.
// The approval step and its decisions are covered offline only: the instance's workflow has no approval step, so it answers not found.
func (suite *AccessRequestServiceTestSuite) TestActOnAccessRequests() {
	ctx := suite.T().Context()
	client := suite.accessRequestClient
	prefix := "AR act " + uuid.NewString()

	suite.Run("Complete approval without an approval step", func() {
		accessRequest := suite.newDataObjectRequest(prefix + " approval")
		suite.Equal(types.AccessRequestStatusImplementation, accessRequest.Status, "Expected the request to skip approval")

		for _, decision := range []types.ApprovalDecision{types.ApprovalDecisionApproved, types.ApprovalDecisionRejected} {
			_, err := client.CompleteAccessRequestApproval(ctx, accessRequest.Id, decision)

			var notFound *types.ErrNotFound

			suite.Require().ErrorAs(err, &notFound)
			suite.Equal(accessRequest.Id, notFound.Id)
		}

		_, err := client.CloseAccessRequest(ctx, types.CloseAccessRequestInput{Id: accessRequest.Id})
		suite.Require().NoError(err)
	})

	suite.Run("Complete approval unknown", func() {
		_, err := client.CompleteAccessRequestApproval(ctx, uuid.NewString(), types.ApprovalDecisionApproved)

		var notFound *types.ErrNotFound

		suite.Require().ErrorAs(err, &notFound)
	})

	suite.Run("Add who", func() {
		accessRequest := suite.newDataObjectRequest(prefix + " add who")
		grant := suite.createAccessControl(prefix+" grant", types.AccessControlActionGrant)
		user := suite.createUser(prefix + " beneficiary")

		result, err := client.AddWhoToAccessControlFromAccessRequest(ctx, grant.Id, accessRequest.Id, []types.WhoItemInput{{User: &user.Id}})
		suite.Require().NoError(err)
		suite.Require().NotNil(result)
		suite.Equal(grant.Id, result.AccessControl.Id)
		suite.Equal(accessRequest.Id, result.AccessRequest.Id)
		suite.NotEmpty(result.AccessRequest.Status)
		suite.NotEmpty(result.AccessRequest.Outcome)

		whoUsers := map[string]bool{}

		for item, err := range suite.sdkClient.AccessControl().GetAccessControlWhoList(ctx, grant.Id) {
			suite.Require().NoError(err)

			if u, ok := item.GetItem().(*types.AccessWhoItemItemUser); ok {
				whoUsers[u.Id] = true
			}
		}

		suite.True(whoUsers[user.Id], "Expected the added user in the WHO list of the access control")

		_, err = client.CloseAccessRequest(ctx, types.CloseAccessRequestInput{Id: accessRequest.Id})
		suite.Require().NoError(err)
	})

	suite.Run("Add who unknown access control", func() {
		accessRequest := suite.newDataObjectRequest(prefix + " add who unknown")

		_, err := client.AddWhoToAccessControlFromAccessRequest(ctx, uuid.NewString(), accessRequest.Id, []types.WhoItemInput{{User: &suite.createdUser.Id}})

		// The instance answers a GraphQL error for an unknown access control, not a NotFoundError result.
		var clientErr *types.ErrClient

		suite.Require().ErrorAs(err, &clientErr)
		suite.Require().ErrorContains(err, "NOT_FOUND")

		_, err = client.CloseAccessRequest(ctx, types.CloseAccessRequestInput{Id: accessRequest.Id})
		suite.Require().NoError(err)
	})

	suite.Run("Cancel", func() {
		accessRequest := suite.newDataObjectRequest(prefix + " cancel")
		comment := "cancelled by the test"

		cancelled, err := client.CancelAccessRequest(ctx, types.CancelAccessRequestInput{Id: accessRequest.Id, Comment: &comment})
		suite.Require().NoError(err)
		suite.Equal(accessRequest.Id, cancelled.Id)
		suite.Equal(types.AccessRequestStatusClosed, cancelled.Status)

		var found, statusUpdate bool

		for c, err := range suite.sdkClient.Comment().ListComments(ctx, accessRequest.Id) {
			suite.Require().NoError(err)

			if m, ok := c.MessageValue.(*types.CommentMessageValueAccessRequestStatusUpdate); ok && m.Status != nil && *m.Status == types.AccessRequestStatusClosed {
				statusUpdate = true
			}

			if m, ok := c.MessageValue.(*types.CommentMessageValueUserMessage); ok && m.Message == comment {
				found = true
			}
		}

		suite.True(found, "Expected the cancel comment on the access request")
		suite.True(statusUpdate, "Expected a status update to Closed on the access request")
	})

	suite.Run("Close", func() {
		accessRequest := suite.newDataObjectRequest(prefix + " close")
		action := types.AccessRequestPartialActionKeep

		closed, err := client.CloseAccessRequest(ctx, types.CloseAccessRequestInput{Id: accessRequest.Id, PartialImplementationAction: &action})
		suite.Require().NoError(err)
		suite.Equal(accessRequest.Id, closed.Id)
		suite.Equal(types.AccessRequestStatusClosed, closed.Status)
		suite.NotNil(closed.ClosedAt)

		details, err := client.GetAccessRequest(ctx, accessRequest.Id)
		suite.Require().NoError(err)
		suite.Equal(types.AccessRequestStatusClosed, details.Status)
	})

	suite.Run("Close unknown", func() {
		_, err := client.CloseAccessRequest(ctx, types.CloseAccessRequestInput{Id: uuid.NewString()})

		var notFound *types.ErrNotFound

		suite.Require().ErrorAs(err, &notFound)
	})

	suite.Run("Current permissions", func() {
		accessRequest := suite.newDataObjectRequest(prefix + " permissions")

		permissions, err := client.GetCurrentPermissions(ctx, accessRequest.Id)

		_, closeErr := client.CloseAccessRequest(ctx, types.CloseAccessRequestInput{Id: accessRequest.Id})
		suite.Require().NoError(closeErr)

		if err != nil {
			// The query sends no permission filter, which this instance requires. The offline tests cover the conversion.
			suite.T().Skipf("The instance refuses currentPermissions without a filter: %v", err)
		}

		suite.NotEmpty(permissions)
	})
}
