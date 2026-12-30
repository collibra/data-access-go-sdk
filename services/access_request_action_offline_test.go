package services_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

const accessRequestActionPayload = `{"__typename":"AccessRequest","id":"ar1","status":"Closed","outcome":"Rejected"}`

// accessRequestActions calls each action with the id "ar1", and returns the answer field of its response.
var accessRequestActions = map[string]struct {
	field string
	call  func(ctx context.Context, client *services.AccessRequestClient) error
}{
	"currentPermissions": {"accessRequest", func(ctx context.Context, client *services.AccessRequestClient) error {
		_, err := client.GetCurrentPermissions(ctx, "ar1")

		return err //nolint:wrapcheck
	}},
	"completeApproval": {"completeAccessRequestApproval", func(ctx context.Context, client *services.AccessRequestClient) error {
		_, err := client.CompleteAccessRequestApproval(ctx, "ar1", types.ApprovalDecisionApproved)

		return err //nolint:wrapcheck
	}},
	"addWho": {"addWhoToAccessControlFromAccessRequest", func(ctx context.Context, client *services.AccessRequestClient) error {
		_, err := client.AddWhoToAccessControlFromAccessRequest(ctx, "ac1", "ar1", nil)

		return err //nolint:wrapcheck
	}},
	"cancel": {"cancelAccessRequest", func(ctx context.Context, client *services.AccessRequestClient) error {
		_, err := client.CancelAccessRequest(ctx, types.CancelAccessRequestInput{Id: "ar1"})

		return err //nolint:wrapcheck
	}},
	"close": {"closeAccessRequest", func(ctx context.Context, client *services.AccessRequestClient) error {
		_, err := client.CloseAccessRequest(ctx, types.CloseAccessRequestInput{Id: "ar1"})

		return err //nolint:wrapcheck
	}},
}

func TestAccessRequestActionErrors(t *testing.T) {
	for name, action := range accessRequestActions {
		for kind, payload := range accessRequestErrors {
			t.Run(name+" "+kind, func(t *testing.T) {
				client, _ := stubAccessRequestClient(`{"` + action.field + `":` + payload + `}`)
				err := action.call(t.Context(), client)
				assertAccessRequestError(t, kind, err)

				if kind == "notFound" {
					assert.ErrorContains(t, err, `"ar1"`, "Expected the ID of the access request in the error")
				}
			})
		}

		t.Run(name+" unknown type", func(t *testing.T) {
			client, _ := stubAccessRequestClient(`{"` + action.field + `":null}`)
			require.ErrorIs(t, action.call(t.Context(), client), types.ErrUnknownType)
		})

		t.Run(name+" client error", func(t *testing.T) {
			client := services.NewAccessRequestClient(&fakeGraphQLClient{err: errTransport})
			err := action.call(t.Context(), client)

			var target *types.ErrClient

			require.ErrorAs(t, err, &target)
			assert.ErrorContains(t, err, errTransport.Error())
		})
	}
}

func TestAccessRequestGetCurrentPermissions(t *testing.T) {
	client, fake := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","currentPermissions":[{"scope":"access_request","action":"cancel"},{"scope":"access_request","action":"close"}]}}`)

	permissions, err := client.GetCurrentPermissions(t.Context(), "ar1")
	require.NoError(t, err)
	require.Len(t, permissions, 2)
	assert.Equal(t, "cancel", permissions[0].Action)
	assert.Equal(t, "close", permissions[1].Action)
	assert.Equal(t, "ar1", fake.variables["id"])
}

func TestAccessRequestCompleteApprovalSendsDecision(t *testing.T) {
	client, fake := stubAccessRequestClient(`{"completeAccessRequestApproval":` + accessRequestActionPayload + `}`)

	accessRequest, err := client.CompleteAccessRequestApproval(t.Context(), "ar1", types.ApprovalDecisionRejected)
	require.NoError(t, err)
	assert.Equal(t, "ar1", accessRequest.Id)
	assert.Equal(t, types.AccessRequestStatusClosed, accessRequest.Status)
	assert.Equal(t, "ar1", fake.variables["accessRequestId"])
	assert.Equal(t, "Rejected", fake.variables["decision"])
}

func TestAccessRequestAddWhoReturnsControlAndRequest(t *testing.T) {
	client, fake := stubAccessRequestClient(`{"addWhoToAccessControlFromAccessRequest":{"__typename":"AccessControlFromAccessRequest",
		"accessControl":{"id":"ac1","name":"Grant"},"accessRequest":{"id":"ar1","status":"Implementation","outcome":"None"}}}`)

	user := "u1"
	result, err := client.AddWhoToAccessControlFromAccessRequest(t.Context(), "ac1", "ar1", []types.WhoItemInput{{User: &user}})
	require.NoError(t, err)
	assert.Equal(t, "ac1", result.AccessControl.Id)
	assert.Equal(t, "ar1", result.AccessRequest.Id)
	assert.Equal(t, types.AccessRequestStatusImplementation, result.AccessRequest.Status)
	assert.Equal(t, "ac1", fake.variables["accessControlId"])
	assert.Equal(t, "ar1", fake.variables["accessRequestId"])
	assert.Equal(t, []any{map[string]any{"user": "u1"}}, fake.variables["toAdd"])
}

func TestAccessRequestCancelAndCloseSendInput(t *testing.T) {
	comment := "because"
	action := types.AccessRequestPartialActionCleanup

	t.Run("cancel", func(t *testing.T) {
		client, fake := stubAccessRequestClient(`{"cancelAccessRequest":` + accessRequestActionPayload + `}`)

		accessRequest, err := client.CancelAccessRequest(t.Context(), types.CancelAccessRequestInput{Id: "ar1", Comment: &comment, PartialImplementationAction: &action})
		require.NoError(t, err)
		assert.Equal(t, "ar1", accessRequest.Id)
		assert.Equal(t, map[string]any{"id": "ar1", "comment": "because", "partialImplementationAction": "CleanUp"}, fake.variables["input"])
		assert.Len(t, fake.variables, 1, "Only input is sent")
	})

	t.Run("close", func(t *testing.T) {
		client, fake := stubAccessRequestClient(`{"closeAccessRequest":` + accessRequestActionPayload + `}`)

		keep := types.AccessRequestPartialActionKeep
		accessRequest, err := client.CloseAccessRequest(t.Context(), types.CloseAccessRequestInput{Id: "ar1", Comment: &comment, PartialImplementationAction: &keep})
		require.NoError(t, err)
		assert.Equal(t, "ar1", accessRequest.Id)
		assert.Equal(t, map[string]any{"id": "ar1", "comment": "because", "partialImplementationAction": "Keep"}, fake.variables["input"])
		assert.Len(t, fake.variables, 1, "Only input is sent")
	})

	t.Run("optional fields are omitted", func(t *testing.T) {
		client, fake := stubAccessRequestClient(`{"closeAccessRequest":` + accessRequestActionPayload + `}`)

		_, err := client.CloseAccessRequest(t.Context(), types.CloseAccessRequestInput{Id: "ar1"})
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"id": "ar1"}, fake.variables["input"])
	})
}

func TestAccessRequestCompleteApprovalApproved(t *testing.T) {
	client, fake := stubAccessRequestClient(`{"completeAccessRequestApproval":{"__typename":"AccessRequest","id":"ar1","status":"Implementation","outcome":"None"}}`)

	accessRequest, err := client.CompleteAccessRequestApproval(t.Context(), "ar1", types.ApprovalDecisionApproved)
	require.NoError(t, err)
	assert.Equal(t, types.AccessRequestStatusImplementation, accessRequest.Status)
	assert.Equal(t, "Approved", fake.variables["decision"])
}
