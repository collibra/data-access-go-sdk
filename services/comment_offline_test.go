package services_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

func stubCommentClient(data string) (*services.CommentClient, *fakeGraphQLClient) {
	fake := &fakeGraphQLClient{data: data}

	return services.NewCommentClient(fake), fake
}

const commentConnection = `{"__typename":"CommentConnection","pageInfo":{"hasNextPage":true},"edges":[
	{"cursor":"c1","node":{"id":"m1","entityId":"ar1","messageValue":{"__typename":"UserMessage","message":"hello"}}},
	{"cursor":"c2","node":null},
	{"cursor":"c3","node":{"id":"m2","entityId":"ar1","messageValue":{"__typename":"AccessRequestStatusUpdate","status":"Closed","outcome":"Rejected"}}}]}`

func TestCommentErrorsAndClientErrors(t *testing.T) {
	calls := map[string]struct {
		data func(payload string) string
		call func(ctx context.Context, client *services.CommentClient) error
	}{
		"list": {
			func(payload string) string { return `{"comments":` + payload + `}` },
			func(ctx context.Context, client *services.CommentClient) error {
				_, err := client.ListCommentsPage(ctx, "ar1", types.PageRequest{})

				return err //nolint:wrapcheck
			},
		},
		"thread": {
			func(payload string) string { return `{"comment":` + payload + `}` },
			func(ctx context.Context, client *services.CommentClient) error {
				_, err := client.ListCommentThreadPage(ctx, "ar1", "m1", types.PageRequest{})

				return err //nolint:wrapcheck
			},
		},
		"nested thread": {
			func(payload string) string {
				return `{"comment":{"__typename":"Comment","entityId":"ar1","thread":` + payload + `}}`
			},
			func(ctx context.Context, client *services.CommentClient) error {
				_, err := client.ListCommentThreadPage(ctx, "ar1", "m1", types.PageRequest{})

				return err //nolint:wrapcheck
			},
		},
		"create": {
			func(payload string) string { return `{"createComment":` + payload + `}` },
			func(ctx context.Context, client *services.CommentClient) error {
				_, err := client.CreateComment(ctx, types.CommentInput{EntityId: "ar1", EntityType: types.EntityTypeAccessrequest, Message: "hi"})

				return err //nolint:wrapcheck
			},
		},
		"update": {
			func(payload string) string { return `{"updateComment":` + payload + `}` },
			func(ctx context.Context, client *services.CommentClient) error {
				_, err := client.UpdateComment(ctx, types.CommentUpdateInput{Id: "m1", Message: "hi"})

				return err //nolint:wrapcheck
			},
		},
		"delete": {
			func(payload string) string { return `{"deleteComment":` + payload + `}` },
			func(ctx context.Context, client *services.CommentClient) error {
				return client.DeleteComment(ctx, "m1")
			},
		},
	}

	for name, c := range calls {
		for kind, payload := range accessRequestErrors {
			t.Run(name+" "+kind, func(t *testing.T) {
				client, _ := stubCommentClient(c.data(payload))
				assertAccessRequestError(t, kind, c.call(t.Context(), client))
			})
		}

		t.Run(name+" unknown type", func(t *testing.T) {
			client, _ := stubCommentClient(c.data(`null`))
			require.ErrorIs(t, c.call(t.Context(), client), types.ErrUnknownType)
		})

		t.Run(name+" client error", func(t *testing.T) {
			client := services.NewCommentClient(&fakeGraphQLClient{err: errTransport})
			err := c.call(t.Context(), client)

			var target *types.ErrClient

			require.ErrorAs(t, err, &target)
			assert.ErrorContains(t, err, errTransport.Error())
		})
	}
}

func TestCommentListForwardsCursorLimitAndOrder(t *testing.T) {
	client, fake := stubCommentClient(`{"comments":` + commentConnection + `}`)
	after := "prev"

	page, err := client.ListCommentsPage(t.Context(), "ar1", types.PageRequest{After: &after, Limit: 7})
	require.NoError(t, err)
	assert.Equal(t, "ar1", fake.variables["entityId"])
	assert.Equal(t, "prev", fake.variables["after"])
	assert.EqualValues(t, 7, fake.variables["limit"])
	assert.Equal(t, []any{map[string]any{"createdAt": "Asc"}}, fake.variables["order"], "Default order is createdAt ascending")

	require.Len(t, page.Items, 2, "Null nodes are skipped")
	assert.Equal(t, "m1", page.Items[0].Id)
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "c3", *page.NextCursor)

	desc := types.SortDesc
	_, err = client.ListCommentsPage(t.Context(), "ar1", types.PageRequest{}, services.WithCommentListOrder(types.CommentOrderByInput{CreatedAt: &desc}))
	require.NoError(t, err)
	assert.Equal(t, []any{map[string]any{"createdAt": "Desc"}}, fake.variables["order"])
}

func TestCommentMessageKinds(t *testing.T) {
	client, _ := stubCommentClient(`{"comments":{"__typename":"CommentConnection","pageInfo":{"hasNextPage":false},"edges":[
		{"cursor":"c1","node":{"id":"m1","messageValue":{"__typename":"UserMessage","message":"hello"}}},
		{"cursor":"c2","node":{"id":"m2","messageValue":{"__typename":"AccessRequestStatusUpdate","status":"Closed","outcome":"Rejected"}}},
		{"cursor":"c3","node":{"id":"m3","messageValue":{"__typename":"AccessRequestApprovalDecisionUpdate","performedBy":{"id":"u1","name":"Boss"},"decision":"Rejected","reason":"no"}}},
		{"cursor":"c4","node":{"id":"m4","messageValue":{"__typename":"AccessRequestImplementationUpdate","options":[],"implementedThrough":null}}}]}}`)

	page, err := client.ListCommentsPage(t.Context(), "ar1", types.PageRequest{})
	require.NoError(t, err)
	require.Len(t, page.Items, 4)
	assert.Nil(t, page.NextCursor)

	user, ok := page.Items[0].MessageValue.(*types.CommentMessageValueUserMessage)
	require.True(t, ok)
	assert.Equal(t, "hello", user.Message)

	status, ok := page.Items[1].MessageValue.(*types.CommentMessageValueAccessRequestStatusUpdate)
	require.True(t, ok)
	require.NotNil(t, status.Status)
	assert.Equal(t, types.AccessRequestStatusClosed, *status.Status)

	decision, ok := page.Items[2].MessageValue.(*types.CommentMessageValueAccessRequestApprovalDecisionUpdate)
	require.True(t, ok)
	assert.Equal(t, types.ApprovalDecisionRejected, decision.Decision)

	_, ok = page.Items[3].MessageValue.(*types.CommentMessageValueAccessRequestImplementationUpdate)
	assert.True(t, ok)
}

func TestCommentThreadForwardsCursorAndChecksEntity(t *testing.T) {
	data := `{"comment":{"__typename":"Comment","entityId":"ar1","thread":` + commentConnection + `}}`

	t.Run("forwards", func(t *testing.T) {
		client, fake := stubCommentClient(data)
		after := "prev"

		page, err := client.ListCommentThreadPage(t.Context(), "ar1", "m1", types.PageRequest{After: &after, Limit: 3})
		require.NoError(t, err)
		assert.Equal(t, "m1", fake.variables["commentId"])
		assert.Equal(t, "prev", fake.variables["after"])
		assert.EqualValues(t, 3, fake.variables["limit"])
		assert.Equal(t, []any{map[string]any{"createdAt": "Asc"}}, fake.variables["order"])
		require.Len(t, page.Items, 2, "Null nodes are skipped")
		require.NotNil(t, page.NextCursor)
		assert.Equal(t, "c3", *page.NextCursor)
	})

	t.Run("other entity", func(t *testing.T) {
		client, _ := stubCommentClient(data)

		_, err := client.ListCommentThreadPage(t.Context(), "ar2", "m1", types.PageRequest{})

		var target *types.ErrNotFound

		require.ErrorAs(t, err, &target)
		assert.Equal(t, "m1", target.Id)
	})

	t.Run("iterator", func(t *testing.T) {
		client, _ := stubCommentClient(`{"comment":{"__typename":"Comment","entityId":"ar1","thread":{"__typename":"CommentConnection","pageInfo":{"hasNextPage":false},"edges":[{"cursor":"c1","node":{"id":"m2"}}]}}}`)

		var ids []string

		for comment, err := range client.ListCommentThread(t.Context(), "ar1", "m1") {
			require.NoError(t, err)

			ids = append(ids, comment.Id)
		}

		assert.Equal(t, []string{"m2"}, ids)
	})
}

func TestCommentMutationsSendInput(t *testing.T) {
	const comment = `{"__typename":"Comment","id":"m2","entityId":"ar1","threadId":"m1","messageValue":{"__typename":"UserMessage","message":"reply"}}`

	t.Run("create reply", func(t *testing.T) {
		client, fake := stubCommentClient(`{"createComment":` + comment + `}`)
		threadId := "m1"

		created, err := client.CreateComment(t.Context(), types.CommentInput{EntityId: "ar1", EntityType: types.EntityTypeAccessrequest, ThreadId: &threadId, Message: "reply"})
		require.NoError(t, err)
		assert.Equal(t, "m2", created.Id)
		require.NotNil(t, created.ThreadId)
		assert.Equal(t, "m1", *created.ThreadId)
		assert.Equal(t, map[string]any{"entityId": "ar1", "entityType": string(types.EntityTypeAccessrequest), "threadId": "m1", "message": "reply"}, fake.variables["input"])
	})

	t.Run("update", func(t *testing.T) {
		client, fake := stubCommentClient(`{"updateComment":` + comment + `}`)

		updated, err := client.UpdateComment(t.Context(), types.CommentUpdateInput{Id: "m2", Message: "changed"})
		require.NoError(t, err)
		assert.Equal(t, "m2", updated.Id)
		assert.Equal(t, map[string]any{"id": "m2", "message": "changed"}, fake.variables["input"])
	})

	t.Run("delete", func(t *testing.T) {
		client, fake := stubCommentClient(`{"deleteComment":{"__typename":"DeleteComment","success":true}}`)

		require.NoError(t, client.DeleteComment(t.Context(), "m2"))
		assert.Equal(t, "m2", fake.variables["id"])
	})

	t.Run("delete without success", func(t *testing.T) {
		client, _ := stubCommentClient(`{"deleteComment":{"__typename":"DeleteComment","success":false}}`)

		var target *types.ErrInvalidInput

		require.ErrorAs(t, client.DeleteComment(t.Context(), "m2"), &target)
	})
}

func TestCommentClientAccessor(t *testing.T) {
	assert.NotNil(t, services.NewCommentClient(&fakeGraphQLClient{}))
}
