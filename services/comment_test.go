package services_test

import (
	"github.com/google/uuid"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

func (suite *AccessRequestServiceTestSuite) createComment(accessRequestId string, message string, threadId *string) *types.Comment {
	comment, err := suite.sdkClient.Comment().CreateComment(suite.T().Context(), types.CommentInput{
		EntityId:   accessRequestId,
		EntityType: types.EntityTypeAccessrequest,
		ThreadId:   threadId,
		Message:    message,
	})
	suite.Require().NoError(err, "Failed to create comment")
	suite.Require().NotNil(comment)

	suite.T().Cleanup(func() {
		// Deleting twice answers not found, which is fine for a comment the test already deleted.
		_ = suite.sdkClient.Comment().DeleteComment(suite.T().Context(), comment.Id)
	})

	return comment
}

func userMessage(comment *types.Comment) (string, bool) {
	message, ok := comment.MessageValue.(*types.CommentMessageValueUserMessage)
	if !ok {
		return "", false
	}

	return message.Message, true
}

// TestComments creates, lists, updates and deletes comments on an access request. The access request is closed at the end.
func (suite *AccessRequestServiceTestSuite) TestComments() {
	ctx := suite.T().Context()
	client := suite.sdkClient.Comment()
	prefix := "AR comment " + uuid.NewString()

	accessRequest := suite.newDataObjectRequest(prefix)
	suite.T().Cleanup(func() {
		_, err := suite.accessRequestClient.CloseAccessRequest(suite.T().Context(), types.CloseAccessRequestInput{Id: accessRequest.Id})
		suite.NoError(err, "Failed to close access request")
	})

	me, err := suite.sdkClient.User().GetCurrentUser(ctx)
	suite.Require().NoError(err)

	first := suite.createComment(accessRequest.Id, prefix+" first", nil)
	second := suite.createComment(accessRequest.Id, prefix+" second", nil)
	third := suite.createComment(accessRequest.Id, prefix+" third", nil)
	reply1 := suite.createComment(accessRequest.Id, prefix+" reply 1", &first.Id)
	reply2 := suite.createComment(accessRequest.Id, prefix+" reply 2", &first.Id)

	suite.Run("Create", func() {
		suite.Equal(accessRequest.Id, first.EntityId)
		suite.Equal(types.EntityTypeAccessrequest, first.EntityType)
		suite.Nil(first.ThreadId)
		suite.Require().NotNil(first.CreatedBy)
		suite.Equal(me.Id, first.CreatedBy.Id)

		message, ok := userMessage(first)
		suite.True(ok, "Expected a user message")
		suite.Equal(prefix+" first", message)
	})

	suite.Run("Create reply", func() {
		suite.Require().NotNil(reply1.ThreadId)
		suite.Equal(first.Id, *reply1.ThreadId)
	})

	suite.Run("List top-level comments", func() {
		var texts []string

		var sawSystemMessage bool

		for comment, err := range client.ListComments(ctx, accessRequest.Id) {
			suite.Require().NoError(err)

			if message, ok := userMessage(comment); ok {
				texts = append(texts, message)
			} else {
				sawSystemMessage = true
			}
		}

		suite.T().Logf("system messages seen on the request: %v", sawSystemMessage)
		suite.Equal([]string{prefix + " first", prefix + " second", prefix + " third"}, texts, "Expected the top-level comments in creation order, without replies")
	})

	suite.Run("List order", func() {
		desc := types.SortDesc

		var texts []string

		for comment, err := range client.ListComments(ctx, accessRequest.Id, services.WithCommentListOrder(types.CommentOrderByInput{CreatedAt: &desc})) {
			suite.Require().NoError(err)

			if message, ok := userMessage(comment); ok {
				texts = append(texts, message)
			}
		}

		suite.Equal([]string{prefix + " third", prefix + " second", prefix + " first"}, texts)
	})

	suite.Run("List pages", func() {
		pagedKeys := assertPagesMatchIterator(&suite.Suite, 2,
			func(after *string) (types.Page[types.Comment], error) {
				return client.ListCommentsPage(ctx, accessRequest.Id, types.PageRequest{After: after, Limit: 2})
			},
			client.ListComments(ctx, accessRequest.Id),
			func(c *types.Comment) string { return c.Id })
		suite.Contains(pagedKeys, first.Id)
		suite.Contains(pagedKeys, second.Id)
		suite.Contains(pagedKeys, third.Id)
		suite.NotContains(pagedKeys, reply1.Id)
	})

	suite.Run("List thread", func() {
		var ids []string

		for comment, err := range client.ListCommentThread(ctx, accessRequest.Id, first.Id) {
			suite.Require().NoError(err)
			suite.Require().NotNil(comment.ThreadId)
			suite.Equal(first.Id, *comment.ThreadId)

			ids = append(ids, comment.Id)
		}

		suite.Equal([]string{reply1.Id, reply2.Id}, ids)

		assertPagesMatchIterator(&suite.Suite, 1,
			func(after *string) (types.Page[types.Comment], error) {
				return client.ListCommentThreadPage(ctx, accessRequest.Id, first.Id, types.PageRequest{After: after, Limit: 1})
			},
			client.ListCommentThread(ctx, accessRequest.Id, first.Id),
			func(c *types.Comment) string { return c.Id })

		for _, err := range client.ListCommentThread(ctx, accessRequest.Id, second.Id) {
			suite.Require().NoError(err)
			suite.Fail("Expected no replies to the second comment")
		}
	})

	suite.Run("List thread of another entity", func() {
		other := suite.newDataObjectRequest(prefix + " other")
		suite.T().Cleanup(func() {
			_, err := suite.accessRequestClient.CloseAccessRequest(suite.T().Context(), types.CloseAccessRequestInput{Id: other.Id})
			suite.NoError(err, "Failed to close access request")
		})

		_, err := client.ListCommentThreadPage(ctx, other.Id, first.Id, types.PageRequest{})

		var notFound *types.ErrNotFound

		suite.Require().ErrorAs(err, &notFound)
		suite.Equal(first.Id, notFound.Id)
	})

	suite.Run("Update", func() {
		updated, err := client.UpdateComment(ctx, types.CommentUpdateInput{Id: second.Id, Message: prefix + " second edited"})
		suite.Require().NoError(err)
		suite.Equal(second.Id, updated.Id)

		message, _ := userMessage(updated)
		suite.Equal(prefix+" second edited", message)
		suite.False(updated.ModifiedAt.Before(second.ModifiedAt))
	})

	suite.Run("Update unknown", func() {
		_, err := client.UpdateComment(ctx, types.CommentUpdateInput{Id: uuid.NewString(), Message: "x"})

		// The instance answers a GraphQL error for an unknown comment, not a NotFoundError result.
		var clientErr *types.ErrClient

		suite.Require().ErrorAs(err, &clientErr)
		suite.Require().ErrorContains(err, "INTERNAL_SERVER_ERROR")
	})

	suite.Run("Delete", func() {
		suite.Require().NoError(client.DeleteComment(ctx, third.Id))

		for comment, err := range client.ListComments(ctx, accessRequest.Id) {
			suite.Require().NoError(err)
			suite.NotEqual(third.Id, comment.Id, "Expected the deleted comment to be gone")
		}

		suite.Require().Error(client.DeleteComment(ctx, third.Id), "Expected an error for a comment that is already deleted")
	})

	suite.Run("Delete a comment with replies", func() {
		suite.Require().NoError(client.DeleteComment(ctx, first.Id))

		for comment, err := range client.ListComments(ctx, accessRequest.Id) {
			suite.Require().NoError(err)
			suite.NotEqual(first.Id, comment.Id)
		}
	})
}
