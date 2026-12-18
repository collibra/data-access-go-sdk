package services_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/Khan/genqlient/graphql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

// fakeGraphQLClient answers every request with a canned GraphQL data payload (or error)
// and records the variables it was sent, so the count and permission calls can be
// tested without a live Data Access instance.
type fakeGraphQLClient struct {
	data      string
	err       error
	variables map[string]any
}

func (f *fakeGraphQLClient) MakeRequest(_ context.Context, req *graphql.Request, resp *graphql.Response) error {
	raw, err := json.Marshal(req.Variables)
	if err != nil {
		return err
	}

	f.variables = map[string]any{}
	if err := json.Unmarshal(raw, &f.variables); err != nil {
		return err
	}

	if f.err != nil {
		return f.err
	}

	return json.Unmarshal([]byte(f.data), resp.Data)
}

var errTransport = errors.New("transport failed")

func newCountClient(data string) (*services.AccessControlClient, *fakeGraphQLClient) {
	fake := &fakeGraphQLClient{data: data}

	return services.NewAccessControlClient(fake), fake
}

func failingCountClient() *services.AccessControlClient {
	return services.NewAccessControlClient(&fakeGraphQLClient{err: errTransport})
}

func assertNotFound(t *testing.T, err error) {
	t.Helper()

	var notFound *types.ErrNotFound
	require.ErrorAs(t, err, &notFound)
}

func assertPermissionDenied(t *testing.T, err error) {
	t.Helper()

	var denied *types.ErrPermissionDenied
	require.ErrorAs(t, err, &denied)
}

func assertClientError(t *testing.T, err error) {
	t.Helper()

	var clientErr *types.ErrClient
	require.ErrorAs(t, err, &clientErr)
	require.ErrorContains(t, err, errTransport.Error())
}

const (
	notFoundResult         = `{"accessControl":{"__typename":"NotFoundError","message":"no such access control"}}`
	permissionDeniedResult = `{"accessControl":{"__typename":"PermissionDeniedError","message":"not allowed"}}`
	invalidInputResult     = `{"accessControl":{"__typename":"InvalidInputError"}}`
)

func TestGetAccessControlWhoCount(t *testing.T) {
	ctx := t.Context()

	t.Run("counts the direct who items without unpack or filter", func(t *testing.T) {
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfWho":{"total":3,"limitedCount":"3"}}}`)

		count, err := client.GetAccessControlWhoCount(ctx, "ac-1")

		require.NoError(t, err)
		require.NotNil(t, count.Total)
		assert.Equal(t, 3, *count.Total)
		require.NotNil(t, count.LimitedCount)
		assert.Equal(t, "3", *count.LimitedCount)
		assert.Equal(t, "ac-1", fake.variables["id"])
		assert.NotContains(t, fake.variables, "unpack")
		assert.NotContains(t, fake.variables, "filter")
	})

	t.Run("passes unpack and the filter for one beneficiary", func(t *testing.T) {
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfWho":{"total":1}}}`)
		user := "user-1"

		count, err := client.GetAccessControlWhoCount(ctx, "ac-1",
			services.WithAccessControlWhoCountUnpack(true),
			services.WithAccessControlWhoCountFilter(&types.AccessControlWhoListFilter{TargetUser: &user}),
		)

		require.NoError(t, err)
		require.NotNil(t, count.Total)
		assert.Equal(t, 1, *count.Total)
		assert.Nil(t, count.LimitedCount)
		assert.Equal(t, true, fake.variables["unpack"])
		assert.Equal(t, map[string]any{"targetUser": "user-1"}, fake.variables["filter"])
	})

	t.Run("does not send unpack when it is false", func(t *testing.T) {
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfWho":{"total":0}}}`)

		_, err := client.GetAccessControlWhoCount(ctx, "ac-1", services.WithAccessControlWhoCountUnpack(false))

		require.NoError(t, err)
		assert.NotContains(t, fake.variables, "unpack")
	})

	t.Run("not found", func(t *testing.T) {
		client, _ := newCountClient(notFoundResult)

		_, err := client.GetAccessControlWhoCount(ctx, "missing")

		assertNotFound(t, err)
	})

	t.Run("permission denied", func(t *testing.T) {
		client, _ := newCountClient(permissionDeniedResult)

		_, err := client.GetAccessControlWhoCount(ctx, "ac-1")

		assertPermissionDenied(t, err)
	})

	t.Run("unexpected result type", func(t *testing.T) {
		client, _ := newCountClient(invalidInputResult)

		_, err := client.GetAccessControlWhoCount(ctx, "ac-1")

		require.ErrorIs(t, err, types.ErrUnknownType)
	})

	t.Run("client error", func(t *testing.T) {
		_, err := failingCountClient().GetAccessControlWhoCount(ctx, "ac-1")

		assertClientError(t, err)
	})
}

func TestGetAccessControlWhatDataObjectCount(t *testing.T) {
	ctx := t.Context()

	t.Run("returns the count", func(t *testing.T) {
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfDataObjects":{"limitedCount":"1000+"}}}`)

		count, err := client.GetAccessControlWhatDataObjectCount(ctx, "ac-1")

		require.NoError(t, err)
		assert.Nil(t, count.Total)
		require.NotNil(t, count.LimitedCount)
		assert.Equal(t, "1000+", *count.LimitedCount)
		assert.Equal(t, "ac-1", fake.variables["id"])
	})

	t.Run("no count returned is an empty count", func(t *testing.T) {
		client, _ := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfDataObjects":null}}`)

		count, err := client.GetAccessControlWhatDataObjectCount(ctx, "ac-1")

		require.NoError(t, err)
		assert.Equal(t, &types.Count{}, count)
	})

	t.Run("not found", func(t *testing.T) {
		client, _ := newCountClient(notFoundResult)

		_, err := client.GetAccessControlWhatDataObjectCount(ctx, "missing")

		assertNotFound(t, err)
	})

	t.Run("permission denied", func(t *testing.T) {
		client, _ := newCountClient(permissionDeniedResult)

		_, err := client.GetAccessControlWhatDataObjectCount(ctx, "ac-1")

		assertPermissionDenied(t, err)
	})

	t.Run("unexpected result type", func(t *testing.T) {
		client, _ := newCountClient(invalidInputResult)

		_, err := client.GetAccessControlWhatDataObjectCount(ctx, "ac-1")

		require.ErrorIs(t, err, types.ErrUnknownType)
	})

	t.Run("client error", func(t *testing.T) {
		_, err := failingCountClient().GetAccessControlWhatDataObjectCount(ctx, "ac-1")

		assertClientError(t, err)
	})
}

func TestGetAccessControlWhatAccessControlCount(t *testing.T) {
	ctx := t.Context()

	t.Run("passes the filter and returns the count", func(t *testing.T) {
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfWhatAccessControls":{"total":2,"limitedCount":"2"}}}`)
		search := "sales"

		count, err := client.GetAccessControlWhatAccessControlCount(ctx, "ac-1", &types.AccessControlWhatAccessControlFilterInput{Search: &search})

		require.NoError(t, err)
		require.NotNil(t, count.Total)
		assert.Equal(t, 2, *count.Total)
		assert.Equal(t, map[string]any{"search": "sales"}, fake.variables["filter"])
	})

	t.Run("a nil filter sends none", func(t *testing.T) {
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfWhatAccessControls":{"total":0}}}`)

		_, err := client.GetAccessControlWhatAccessControlCount(ctx, "ac-1", nil)

		require.NoError(t, err)
		assert.NotContains(t, fake.variables, "filter")
	})

	t.Run("no count returned is an empty count", func(t *testing.T) {
		client, _ := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfWhatAccessControls":null}}`)

		count, err := client.GetAccessControlWhatAccessControlCount(ctx, "ac-1", nil)

		require.NoError(t, err)
		assert.Equal(t, &types.Count{}, count)
	})

	t.Run("not found", func(t *testing.T) {
		client, _ := newCountClient(notFoundResult)

		_, err := client.GetAccessControlWhatAccessControlCount(ctx, "missing", nil)

		assertNotFound(t, err)
	})

	t.Run("permission denied", func(t *testing.T) {
		client, _ := newCountClient(permissionDeniedResult)

		_, err := client.GetAccessControlWhatAccessControlCount(ctx, "ac-1", nil)

		assertPermissionDenied(t, err)
	})

	t.Run("unexpected result type", func(t *testing.T) {
		client, _ := newCountClient(invalidInputResult)

		_, err := client.GetAccessControlWhatAccessControlCount(ctx, "ac-1", nil)

		require.ErrorIs(t, err, types.ErrUnknownType)
	})

	t.Run("client error", func(t *testing.T) {
		_, err := failingCountClient().GetAccessControlWhatAccessControlCount(ctx, "ac-1", nil)

		assertClientError(t, err)
	})
}

func TestGetCurrentPermissions(t *testing.T) {
	ctx := t.Context()

	t.Run("returns the permissions", func(t *testing.T) {
		client, _ := newCountClient(`{"currentPermissions":[{"scope":"access_control","action":"createGrant"},{"scope":"access_control","action":"createShare"}]}`)

		permissions, err := client.GetCurrentPermissions(ctx, &types.PermissionFilter{})

		require.NoError(t, err)
		assert.Equal(t, []types.GetCurrentPermissionsCurrentPermissionsApplicationPermission{
			{Scope: "access_control", Action: "createGrant"},
			{Scope: "access_control", Action: "createShare"},
		}, permissions)
	})

	t.Run("a nil filter sends an empty filter", func(t *testing.T) {
		client, fake := newCountClient(`{"currentPermissions":[]}`)

		permissions, err := client.GetCurrentPermissions(ctx, nil)

		require.NoError(t, err)
		assert.Empty(t, permissions)
		assert.Equal(t, map[string]any{}, fake.variables["filter"])
	})

	t.Run("client error", func(t *testing.T) {
		_, err := failingCountClient().GetCurrentPermissions(ctx, nil)

		assertClientError(t, err)
	})
}
