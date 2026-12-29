package services_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Khan/genqlient/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

// accessRequestStub answers every request with a canned JSON data document and keeps the variables it was sent.
type accessRequestStub struct {
	data      string
	variables map[string]any
}

func (c *accessRequestStub) MakeRequest(_ context.Context, req *graphql.Request, resp *graphql.Response) error {
	raw, err := json.Marshal(req.Variables)
	if err != nil {
		return err //nolint:wrapcheck
	}

	if err := json.Unmarshal(raw, &c.variables); err != nil {
		return err //nolint:wrapcheck
	}

	return json.Unmarshal([]byte(c.data), resp.Data) //nolint:wrapcheck
}

func stubAccessRequestClient(data string) (*services.AccessRequestClient, *accessRequestStub) {
	stub := &accessRequestStub{data: data}

	return services.NewAccessRequestClient(stub), stub
}

// accessRequestErrors are the error answers of the server, by the kind assertAccessRequestError checks.
var accessRequestErrors = map[string]string{
	"denied":   `{"__typename":"PermissionDeniedError","message":"no access"}`,
	"notFound": `{"__typename":"NotFoundError","message":"gone"}`,
	"invalid":  `{"__typename":"InvalidInputError","message":"bad"}`,
}

func TestAccessRequestGetErrors(t *testing.T) {
	for kind, payload := range accessRequestErrors {
		t.Run(kind, func(t *testing.T) {
			client, _ := stubAccessRequestClient(`{"accessRequest":` + payload + `}`)
			_, err := client.GetAccessRequest(t.Context(), "ar1")
			assertAccessRequestError(t, kind, err)
		})
	}

	t.Run("unknown type", func(t *testing.T) {
		client, _ := stubAccessRequestClient(`{"accessRequest":null}`)
		_, err := client.GetAccessRequest(t.Context(), "ar1")
		require.ErrorIs(t, err, types.ErrUnknownType)
	})
}

func TestAccessRequestGetNilAssignee(t *testing.T) {
	client, _ := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","id":"ar1","implementationAssignees":[null]}}`)

	details, err := client.GetAccessRequest(t.Context(), "ar1")
	require.NoError(t, err)
	require.Len(t, details.ImplementationAssignees, 1)
	assert.Nil(t, details.ImplementationAssignees[0])
}

func TestAccessRequestGetAssigneeThroughGroup(t *testing.T) {
	client, _ := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","id":"ar1","status":"Implementation","outcome":"None",
		"processingSteps":["Created","Implementation"],"createdBy":{"id":"u1","name":"Creator"},
		"implementationAssignees":[{"__typename":"User","id":"u2","name":"Direct"},{"__typename":"AccessControl","id":"g1","name":"Group","action":"Group","state":"Active"}]}}`)

	details, err := client.GetAccessRequest(t.Context(), "ar1")
	require.NoError(t, err)
	assert.Equal(t, "u1", details.CreatedBy.Id)
	require.Len(t, details.ImplementationAssignees, 2)

	user, ok := (*details.ImplementationAssignees[0]).(*types.AccessRequestDetailsImplementationAssigneesUser)
	require.True(t, ok)
	assert.Equal(t, "u2", user.Id)

	group, ok := (*details.ImplementationAssignees[1]).(*types.AccessRequestDetailsImplementationAssigneesAccessControl)
	require.True(t, ok)
	assert.Equal(t, "g1", group.Id)
	assert.Equal(t, types.AccessControlActionGroup, group.Action)
}

func TestAccessRequestListForwardsFilterAndOrder(t *testing.T) {
	client, stub := stubAccessRequestClient(`{"accessRequests":{"__typename":"AccessRequestConnection","pageInfo":{"hasNextPage":false},"edges":[{"cursor":"c1","node":{"id":"ar1"}}]}}`)

	createdBy := "u1"
	name := types.SortDesc
	page, err := client.ListAccessRequestsPage(t.Context(), types.PageRequest{Limit: 5},
		services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{CreatedBy: &createdBy, Assignees: []string{"u2"}, States: []types.AccessRequestStatus{types.AccessRequestStatusClosed}}),
		services.WithAccessRequestListOrder(types.AccessRequestOrderByInput{Name: &name}))
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, "ar1", page.Items[0].Id)
	assert.Nil(t, page.NextCursor, "Last page has no cursor")

	assert.EqualValues(t, 5, stub.variables["limit"])
	assert.Equal(t, map[string]any{"createdBy": "u1", "assignees": []any{"u2"}, "states": []any{"Closed"}}, stub.variables["filter"])
	assert.Equal(t, []any{map[string]any{"name": "Desc"}}, stub.variables["order"])
}

func TestAccessRequestListNextCursor(t *testing.T) {
	client, _ := stubAccessRequestClient(`{"accessRequests":{"__typename":"AccessRequestConnection","pageInfo":{"hasNextPage":true},"edges":[{"cursor":"c1","node":{"id":"ar1"}},{"cursor":"c2","node":{"id":"ar2"}}]}}`)

	page, err := client.ListAccessRequestsPage(t.Context(), types.PageRequest{Limit: 2})
	require.NoError(t, err)
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "c2", *page.NextCursor)
}

func TestAccessRequestListErrors(t *testing.T) {
	for kind, payload := range accessRequestErrors {
		t.Run(kind, func(t *testing.T) {
			client, _ := stubAccessRequestClient(`{"accessRequests":` + payload + `}`)
			_, err := client.ListAccessRequestsPage(t.Context(), types.PageRequest{})
			assertAccessRequestError(t, kind, err)
		})
	}

	t.Run("unknown type", func(t *testing.T) {
		client, _ := stubAccessRequestClient(`{"accessRequests":null}`)
		_, err := client.ListAccessRequestsPage(t.Context(), types.PageRequest{})
		require.ErrorIs(t, err, types.ErrUnknownType)
	})
}

func assertAccessRequestError(t *testing.T, kind string, err error) {
	t.Helper()
	require.Error(t, err)

	switch kind {
	case "denied":
		var target *types.ErrPermissionDenied

		require.ErrorAs(t, err, &target)
	case "notFound":
		var target *types.ErrNotFound

		require.ErrorAs(t, err, &target)
	case "invalid":
		var target *types.ErrInvalidInput

		require.ErrorAs(t, err, &target)
	default:
		t.Fatalf("unknown error kind %q", kind)
	}
}

func TestAccessRequestNestedListErrors(t *testing.T) {
	lists := map[string]func(ctx context.Context, client *services.AccessRequestClient) error{
		"whatList": func(ctx context.Context, client *services.AccessRequestClient) error {
			_, err := client.GetAccessRequestWhatListPage(ctx, "ar1", types.PageRequest{})

			return err //nolint:wrapcheck
		},
		"userList": func(ctx context.Context, client *services.AccessRequestClient) error {
			_, err := client.GetAccessRequestUserListPage(ctx, "ar1", types.PageRequest{})

			return err //nolint:wrapcheck
		},
		"accessControlList": func(ctx context.Context, client *services.AccessRequestClient) error {
			_, err := client.GetAccessRequestAccessControlListPage(ctx, "ar1", types.PageRequest{})

			return err //nolint:wrapcheck
		},
	}

	for field, getPage := range lists {
		for kind, payload := range accessRequestErrors {
			answers := map[string]string{
				"request": `{"accessRequest":` + payload + `}`,
				"list":    `{"accessRequest":{"__typename":"AccessRequest","` + field + `":` + payload + `}}`,
			}

			for level, data := range answers {
				t.Run(field+" "+kind+" on "+level, func(t *testing.T) {
					client, _ := stubAccessRequestClient(data)
					err := getPage(t.Context(), client)
					assertAccessRequestError(t, kind, err)

					if kind == "notFound" {
						assert.ErrorContains(t, err, `"ar1"`, "Expected the ID of the access request in the error")
					}
				})
			}
		}

		for level, data := range map[string]string{
			"request": `{"accessRequest":null}`,
			"list":    `{"accessRequest":{"__typename":"AccessRequest","` + field + `":null}}`,
		} {
			t.Run(field+" unknown type on "+level, func(t *testing.T) {
				client, _ := stubAccessRequestClient(data)
				require.ErrorIs(t, getPage(t.Context(), client), types.ErrUnknownType)
			})
		}
	}
}

func TestAccessRequestAccessControlListGroupsAndCursor(t *testing.T) {
	client, stub := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","accessControlList":{"__typename":"AccessControlConnection",
		"pageInfo":{"hasNextPage":true},"edges":[{"cursor":"c1","node":{"id":"g1","name":"A group","action":"Group","state":"Active"}}]}}}`)

	page, err := client.GetAccessRequestAccessControlListPage(t.Context(), "ar1", types.PageRequest{Limit: 1},
		services.WithAccessRequestAccessControlListSearch("group"),
		services.WithAccessRequestAccessControlListFilter(&types.AccessRequestAccessControlListFilterInput{Actions: []types.AccessControlAction{types.AccessControlActionGroup}}))
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, types.AccessControlActionGroup, page.Items[0].Action)
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "c1", *page.NextCursor)

	assert.Equal(t, "group", stub.variables["search"])
	assert.Equal(t, map[string]any{"actions": []any{"Group"}}, stub.variables["filter"])
}

func TestAccessRequestUserListLastPage(t *testing.T) {
	client, stub := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","userList":{"__typename":"UserConnection",
		"pageInfo":{"hasNextPage":false},"edges":[{"cursor":"c1","node":{"id":"u1","name":"Ann"}}]}}}`)

	page, err := client.GetAccessRequestUserListPage(t.Context(), "ar1", types.PageRequest{}, services.WithAccessRequestUserListSearch("an"))
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Nil(t, page.NextCursor)
	assert.Equal(t, "an", stub.variables["search"])
}

func TestAccessRequestWhatListLastPage(t *testing.T) {
	client, stub := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","whatList":{"__typename":"AccessRequestWhatItemConnection",
		"pageInfo":{"hasNextPage":false},"edges":[
		{"cursor":"c1","node":{"outcome":"Implemented","dataObject":{"permissions":["SELECT"],"dataObject":{"id":"do1"}},"accessControl":null}},
		{"cursor":"c2","node":{"outcome":"None","dataObject":null,"accessControl":{"__typename":"AccessControl","id":"ac1","name":"AC","action":"Grant","state":"Active"}}}]}}}`)

	search := "ac"
	page, err := client.GetAccessRequestWhatListPage(t.Context(), "ar1", types.PageRequest{},
		services.WithAccessRequestWhatListFilter(&types.AccessRequestWhatItemFilterByInput{Search: &search}))
	require.NoError(t, err)
	require.Len(t, page.Items, 2)
	assert.Nil(t, page.NextCursor)
	assert.Equal(t, map[string]any{"search": "ac"}, stub.variables["filter"])

	require.NotNil(t, page.Items[0].DataObject)
	assert.Equal(t, []string{"SELECT"}, page.Items[0].DataObject.Permissions)

	require.NotNil(t, page.Items[1].AccessControl)

	ac, ok := (*page.Items[1].AccessControl).(*types.AccessRequestWhatItemAccessControl)
	require.True(t, ok)
	assert.Equal(t, "ac1", ac.Id)
}
