package services_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vektah/gqlparser/v2/gqlerror"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

func TestGetAccessControlWhoListPageUnpack(t *testing.T) {
	ctx := t.Context()

	const whoPage = `{"accessControl":{"__typename":"AccessControl","%s":{"__typename":"AccessWhoItemConnection",
		"pageInfo":{"hasNextPage":true},
		"edges":[{"cursor":"c1","node":{"type":"Grant","item":{"__typename":"User","id":"user-1"}}}]}}}`

	t.Run("unpack reads the who field and passes the filter", func(t *testing.T) {
		client, fake := newCountClient(fmt.Sprintf(whoPage, "who"))
		user := "user-1"

		page, err := client.GetAccessControlWhoListPage(ctx, "ac-1", types.PageRequest{},
			services.WithAccessControlWhoListUnpack(true),
			services.WithAccessControlWhoListFilter(&types.AccessControlWhoListFilter{TargetUser: &user}),
		)

		require.NoError(t, err)
		assert.Equal(t, "GetAccessControlWho", fake.opName)
		assert.Equal(t, true, fake.variables["unpack"])
		assert.Equal(t, map[string]any{"targetUser": "user-1"}, fake.variables["filter"])
		require.Len(t, page.Items, 1)
		assert.Equal(t, "c1", *page.NextCursor)
	})

	t.Run("without unpack the whoList field is read", func(t *testing.T) {
		client, fake := newCountClient(fmt.Sprintf(whoPage, "whoList"))

		page, err := client.GetAccessControlWhoListPage(ctx, "ac-1", types.PageRequest{}, services.WithAccessControlWhoListUnpack(false))

		require.NoError(t, err)
		assert.Equal(t, "GetAccessControlWhoList", fake.opName)
		assert.NotContains(t, fake.variables, "unpack")
		require.Len(t, page.Items, 1)
	})

	t.Run("permission denied on the who field", func(t *testing.T) {
		client, _ := newCountClient(`{"accessControl":{"__typename":"AccessControl","who":{"__typename":"PermissionDeniedError","message":"not allowed"}}}`)

		_, err := client.GetAccessControlWhoListPage(ctx, "ac-1", types.PageRequest{}, services.WithAccessControlWhoListUnpack(true))

		assertPermissionDenied(t, err)
	})

	t.Run("not found", func(t *testing.T) {
		client, _ := newCountClient(notFoundResult)

		_, err := client.GetAccessControlWhoListPage(ctx, "missing", types.PageRequest{}, services.WithAccessControlWhoListUnpack(true))

		assertNotFound(t, err)
	})

	t.Run("permission denied", func(t *testing.T) {
		client, _ := newCountClient(permissionDeniedResult)

		_, err := client.GetAccessControlWhoListPage(ctx, "ac-1", types.PageRequest{}, services.WithAccessControlWhoListUnpack(true))

		assertPermissionDenied(t, err)
	})

	t.Run("client error", func(t *testing.T) {
		_, err := failingCountClient().GetAccessControlWhoListPage(ctx, "ac-1", types.PageRequest{}, services.WithAccessControlWhoListUnpack(true))

		assertClientError(t, err)
	})
}

func newDataObjectFakeClient(data string) (*services.DataObjectClient, *fakeGraphQLClient) {
	fake := &fakeGraphQLClient{data: data}

	return services.NewDataObjectClient(fake), fake
}

var dataObjectNotFoundGraphQLError = gqlerror.List{{
	Message:    "data object not found",
	Extensions: map[string]any{"code": "NOT_FOUND"},
}}

func TestGetDataObjectAccessCount(t *testing.T) {
	ctx := t.Context()

	t.Run("returns the limited count and passes the filter", func(t *testing.T) {
		client, fake := newDataObjectFakeClient(`{"dataObject":{"distinctAccess":{"__typename":"GroupedDataAccessReturnItemConnection","limitedCount":"150+"}}}`)
		search := "sales"

		count, err := client.GetDataObjectAccessCount(ctx, "do-1", &types.AccessFilterInput{Search: &search})

		require.NoError(t, err)
		assert.Equal(t, "150+", count)
		assert.Equal(t, "do-1", fake.variables["dataObjectId"])
		assert.Equal(t, map[string]any{"search": "sales"}, fake.variables["filter"])
	})

	t.Run("no count returned is zero", func(t *testing.T) {
		client, fake := newDataObjectFakeClient(`{"dataObject":{"distinctAccess":{"__typename":"GroupedDataAccessReturnItemConnection","limitedCount":null}}}`)

		count, err := client.GetDataObjectAccessCount(ctx, "do-1", nil)

		require.NoError(t, err)
		assert.Equal(t, "0", count)
		assert.NotContains(t, fake.variables, "filter")
	})

	t.Run("permission denied", func(t *testing.T) {
		client, _ := newDataObjectFakeClient(`{"dataObject":{"distinctAccess":{"__typename":"PermissionDeniedError","message":"not allowed"}}}`)

		_, err := client.GetDataObjectAccessCount(ctx, "do-1", nil)

		assertPermissionDenied(t, err)
	})

	t.Run("invalid input", func(t *testing.T) {
		client, _ := newDataObjectFakeClient(`{"dataObject":{"distinctAccess":{"__typename":"InvalidInputError","message":"bad filter"}}}`)

		_, err := client.GetDataObjectAccessCount(ctx, "do-1", nil)

		var invalid *types.ErrInvalidInput
		require.ErrorAs(t, err, &invalid)
	})

	t.Run("unknown data object", func(t *testing.T) {
		client := services.NewDataObjectClient(&fakeGraphQLClient{err: dataObjectNotFoundGraphQLError})

		_, err := client.GetDataObjectAccessCount(ctx, "missing", nil)

		assertNotFound(t, err)
	})

	t.Run("client error", func(t *testing.T) {
		client := services.NewDataObjectClient(&fakeGraphQLClient{err: errTransport})

		_, err := client.GetDataObjectAccessCount(ctx, "do-1", nil)

		assertClientError(t, err)
	})
}

func TestListDataObjectAccessControlsPage(t *testing.T) {
	ctx := t.Context()

	t.Run("passes the filter and order and returns the access controls", func(t *testing.T) {
		client, fake := newDataObjectFakeClient(`{"dataObject":{"accessControls":{"__typename":"AccessControlConnection",
			"pageInfo":{"hasNextPage":true},
			"edges":[{"cursor":"c1","node":{"id":"mask-1","name":"Mask on email"}},{"cursor":"c2","node":{"id":"grant-1","name":"Sales"}}]}}}`)
		child := types.AccessControlForDataObjectInheritanceDirectionChild
		asc := types.SortAsc

		page, err := client.ListDataObjectAccessControlsPage(ctx, "do-1", types.PageRequest{Limit: 2},
			services.WithDataObjectAccessControlListFilter(&types.AccessControlForDataObjectFilterInput{
				Actions:                      []types.AccessControlAction{types.AccessControlActionMask},
				IncludeDataObjectInheritance: &child,
			}),
			services.WithDataObjectAccessControlListOrder(types.AccessControlOrderByInput{Name: &asc}),
		)

		require.NoError(t, err)
		assert.Equal(t, "ListDataObjectAccessControls", fake.opName)
		assert.Equal(t, "do-1", fake.variables["dataObjectId"])
		assert.InDelta(t, 2, fake.variables["limit"], 0)
		assert.Equal(t, map[string]any{"actions": []any{"Mask"}, "includeDataObjectInheritance": "Child"}, fake.variables["filter"])
		assert.Equal(t, []any{map[string]any{"name": "Asc"}}, fake.variables["order"])
		require.Len(t, page.Items, 2)
		assert.Equal(t, "mask-1", page.Items[0].Id)
		assert.Equal(t, "c2", *page.NextCursor)
	})

	t.Run("the iterator follows the cursor", func(t *testing.T) {
		client, _ := newDataObjectFakeClient(`{"dataObject":{"accessControls":{"__typename":"AccessControlConnection",
			"pageInfo":{"hasNextPage":false},
			"edges":[{"cursor":"c1","node":{"id":"grant-1","name":"Sales"}}]}}}`)

		var ids []string

		for ac, err := range client.ListDataObjectAccessControls(ctx, "do-1") {
			require.NoError(t, err)

			ids = append(ids, ac.Id)
		}

		assert.Equal(t, []string{"grant-1"}, ids)
	})

	t.Run("permission denied", func(t *testing.T) {
		client, _ := newDataObjectFakeClient(`{"dataObject":{"accessControls":{"__typename":"PermissionDeniedError","message":"not allowed"}}}`)

		_, err := client.ListDataObjectAccessControlsPage(ctx, "do-1", types.PageRequest{})

		assertPermissionDenied(t, err)
	})

	t.Run("unknown data object", func(t *testing.T) {
		client := services.NewDataObjectClient(&fakeGraphQLClient{err: dataObjectNotFoundGraphQLError})

		_, err := client.ListDataObjectAccessControlsPage(ctx, "missing", types.PageRequest{})

		assertNotFound(t, err)
	})

	t.Run("client error", func(t *testing.T) {
		client := services.NewDataObjectClient(&fakeGraphQLClient{err: errTransport})

		_, err := client.ListDataObjectAccessControlsPage(ctx, "do-1", types.PageRequest{})

		assertClientError(t, err)
	})
}
