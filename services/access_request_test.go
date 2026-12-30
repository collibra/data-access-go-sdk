package services_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	sdk "github.com/collibra/data-access-go-sdk"
	"github.com/collibra/data-access-go-sdk/internal/schema"
	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
	"github.com/collibra/data-access-go-sdk/utils"
)

type AccessRequestServiceTestSuite struct {
	suite.Suite

	sdkClient           *sdk.CollibraClient
	accessRequestClient *services.AccessRequestClient
	createdDataSource   *schema.DataSource
	createdUser         *schema.User
	dataObjectId        string
}

func TestAccessRequestServiceTestSuite(t *testing.T) {
	suite.Run(t, new(AccessRequestServiceTestSuite))
}

func (suite *AccessRequestServiceTestSuite) SetupSuite() {
	url, clientOptions := utils.GetEnvConfig(&suite.Suite)
	sdkClient, err := sdk.NewClient(url, clientOptions...)
	suite.Require().NoError(err)
	suite.sdkClient = sdkClient

	suite.accessRequestClient = sdkClient.AccessRequest()
	suite.Require().NotNil(suite.accessRequestClient, "Failed to create AccessRequest client")

	dataSourceClient := sdkClient.DataSource()
	suite.Require().NotNil(dataSourceClient, "Failed to create Data Source client")

	dataSource := createDataSource(&suite.Suite, dataSourceClient, nil)
	dataSourceWithMetaData := setDataSourceMetadata(&suite.Suite, dataSourceClient, dataSource.Id, nil)
	suite.createdDataSource = dataSourceWithMetaData

	importDataObjects(&suite.Suite, sdkClient, suite.createdDataSource.Id)

	dataObjectId, err := sdkClient.DataObject().GetDataObjectIdByName(suite.T().Context(), "RAITO_DBT.DEFAULT.CUSTOMER", suite.createdDataSource.Id)
	suite.Require().NoError(err, "Failed to get data object id by name")
	suite.dataObjectId = dataObjectId

	userName := "Test User " + uuid.NewString()
	userEmail := "test.user+" + uuid.NewString() + "@example.com"
	userType := schema.UserTypeHuman
	user, err := sdkClient.User().CreateUser(suite.T().Context(), schema.UserInput{
		Name:  &userName,
		Email: &userEmail,
		Type:  &userType,
	})
	suite.Require().NoError(err, "Failed to create test user")
	suite.Require().NotNil(user, "Created user is nil")
	suite.createdUser = user
}

func (suite *AccessRequestServiceTestSuite) TearDownSuite() {
	ctx := suite.T().Context()
	err := suite.sdkClient.DataSource().DeleteDataSource(ctx, suite.createdDataSource.Id)
	suite.NoError(err, "Failed to delete data source")
}

func (suite *AccessRequestServiceTestSuite) TestCreateAccessRequest() {
	ctx := suite.T().Context()

	name := "Test Access Request " + uuid.NewString()
	description := "Test Access Request Description"
	input := types.AccessRequestInput{
		Name:        &name,
		Description: &description,
		Who: &types.AccessRequestWhoInput{
			Users: []string{suite.createdUser.Id},
		},
		What: []types.AccessRequestWhatInput{
			{
				DataObject: &types.AccessRequestDataObjectWhatInput{
					Id:          suite.dataObjectId,
					Permissions: []string{"SELECT"},
				},
			},
		},
	}

	accessRequest, err := suite.accessRequestClient.CreateAccessRequest(ctx, input)
	suite.Require().NoError(err, "Failed to create AccessRequest")
	suite.Require().NotNil(accessRequest, "Created AccessRequest is nil")
	suite.NotEmpty(accessRequest.Id, "AccessRequest id is empty")
	suite.Require().NotNil(accessRequest.Name, "AccessRequest name is nil")
	suite.Equal(name, *accessRequest.Name)
	suite.Equal(description, accessRequest.Description)
}

func (suite *AccessRequestServiceTestSuite) createAccessControl(name string, action types.AccessControlAction) *types.AccessControl {
	ctx := suite.T().Context()
	dataSource := suite.createdDataSource.Id

	input := types.AccessControlInput{
		Name:        &name,
		Action:      &action,
		DataSources: []types.AccessControlDataSourceInput{{DataSource: dataSource}},
		WhoItems:    []types.WhoItemInput{{User: &suite.createdUser.Id}},
	}
	input.WhatDataObjects = []types.AccessControlWhatInputDO{{
		DataObjectByName: []types.AccessControlWhatDoByNameInput{{DataSource: dataSource, FullName: "RAITO_DBT.DEFAULT.CUSTOMER"}},
	}}

	accessControl, err := suite.sdkClient.AccessControl().CreateAccessControl(ctx, input)
	suite.Require().NoError(err, "Failed to create access control %s", name)
	suite.Require().NotNil(accessControl)

	suite.T().Cleanup(func() {
		suite.NoError(suite.sdkClient.AccessControl().DeleteAccessControl(suite.T().Context(), accessControl.Id), "Failed to delete access control %s", name)
	})

	return accessControl
}

// createUser creates a user; users cannot be deleted through the SDK, so the name is unique.
func (suite *AccessRequestServiceTestSuite) createUser(name string) *types.User {
	email := "test.user+" + uuid.NewString() + "@example.com"
	userType := types.UserTypeHuman

	user, err := suite.sdkClient.User().CreateUser(suite.T().Context(), types.UserInput{Name: &name, Email: &email, Type: &userType})
	suite.Require().NoError(err, "Failed to create user %s", name)
	suite.Require().NotNil(user)

	return user
}

func (suite *AccessRequestServiceTestSuite) createAccessRequest(name string, who types.AccessRequestWhoInput, expiresAt *time.Time, what ...types.AccessRequestWhatInput) *types.AccessRequest {
	accessRequest, err := suite.accessRequestClient.CreateAccessRequest(suite.T().Context(), types.AccessRequestInput{
		Name:                    &name,
		Who:                     &who,
		What:                    what,
		ImplementationExpiresAt: expiresAt,
	})
	suite.Require().NoError(err, "Failed to create access request %s", name)
	suite.Require().NotNil(accessRequest)

	return accessRequest
}

func (suite *AccessRequestServiceTestSuite) listAccessRequestIds(ops ...func(*services.AccessRequestListOptions)) []string {
	var ids []string

	for request, err := range suite.accessRequestClient.ListAccessRequests(suite.T().Context(), ops...) {
		suite.Require().NoError(err, "Error listing access requests")

		ids = append(ids, request.Id)
	}

	return ids
}

// TestReadAccessRequests creates three access requests (access requests cannot be deleted through the API, so they stay on the instance)
// and reads them back through get, list, WHAT list, user list and access control list.
func (suite *AccessRequestServiceTestSuite) TestReadAccessRequests() {
	ctx := suite.T().Context()
	client := suite.accessRequestClient

	me, err := suite.sdkClient.User().GetCurrentUser(ctx)
	suite.Require().NoError(err, "Failed to get current user")

	prefix := "AR " + uuid.NewString()
	grant := suite.createAccessControl(prefix+" a grant", types.AccessControlActionGrant)
	other := suite.createAccessControl(prefix+" b other", types.AccessControlActionGrant)

	dataObject := types.AccessRequestWhatInput{DataObject: &types.AccessRequestDataObjectWhatInput{Id: suite.dataObjectId, Permissions: []string{"SELECT"}}}
	expiresAt := time.Now().Add(30 * 24 * time.Hour).UTC().Truncate(time.Second)
	first := suite.createAccessRequest(prefix+" first", types.AccessRequestWhoInput{Users: []string{suite.createdUser.Id}}, &expiresAt, dataObject)
	// The API does not accept data objects and access controls in one request.
	third := suite.createAccessRequest(prefix+" third", types.AccessRequestWhoInput{Users: []string{suite.createdUser.Id}}, nil,
		types.AccessRequestWhatInput{AccessControl: &types.AccessRequestAccessControlWhatInput{Id: grant.Id}})
	second := suite.createAccessRequest(prefix+" second", types.AccessRequestWhoInput{AccessControls: []string{grant.Id, other.Id}}, nil, dataObject)

	suite.Run("Get", func() {
		details, err := client.GetAccessRequest(ctx, first.Id)
		suite.Require().NoError(err)
		suite.Equal(first.Id, details.Id)
		suite.NotEmpty(details.Status)
		suite.NotEmpty(details.Outcome)
		suite.NotEmpty(details.ProcessingSteps, "Expected processing steps")
		suite.Require().NotNil(details.CreatedBy)
		suite.Equal(me.Id, details.CreatedBy.Id)
		suite.NotEmpty(details.ImplementationAssignees, "Expected implementation assignees")
		suite.Require().NotNil(details.ImplementationExpiresAt, "Expected the requested expiry")
		suite.WithinDuration(expiresAt, *details.ImplementationExpiresAt, time.Second)
	})

	suite.Run("Get unknown", func() {
		_, err := client.GetAccessRequest(ctx, uuid.NewString())
		suite.Require().Error(err)
		suite.T().Logf("unknown id error: %v", err)

		var notFound *types.ErrNotFound

		suite.ErrorAs(err, &notFound)
	})

	suite.Run("List filter by createdBy and search", func() {
		mine := suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{CreatedBy: &me.Id, Search: &prefix}))
		suite.ElementsMatch([]string{first.Id, second.Id, third.Id}, mine)

		others := suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{CreatedBy: &suite.createdUser.Id, Search: &prefix}))
		suite.Empty(others, "The beneficiary did not create these requests")
	})

	suite.Run("List filter by states, outcomes and datasource", func() {
		search := prefix
		statuses := map[string][]string{}
		outcomes := map[string][]string{}

		for _, id := range []string{first.Id, second.Id, third.Id} {
			details, err := client.GetAccessRequest(ctx, id)
			suite.Require().NoError(err)
			suite.T().Logf("request %s: status=%s outcome=%s", id, details.Status, details.Outcome)

			statuses[string(details.Status)] = append(statuses[string(details.Status)], id)
			outcomes[string(details.Outcome)] = append(outcomes[string(details.Outcome)], id)
		}

		// With a single status or outcome, a server that ignores the filter would pass.
		suite.Require().Greater(len(statuses), 1, "Expected requests in different statuses")
		suite.Require().Greater(len(outcomes), 1, "Expected requests with different outcomes")

		for status, expected := range statuses {
			got := suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search, States: []types.AccessRequestStatus{types.AccessRequestStatus(status)}}))
			suite.ElementsMatch(expected, got, "states filter %s", status)
		}

		for outcome, expected := range outcomes {
			got := suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search, Outcomes: []types.AccessRequestOutcome{types.AccessRequestOutcome(outcome)}}))
			suite.ElementsMatch(expected, got, "outcomes filter %s", outcome)
		}

		suite.Empty(suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search, Outcomes: []types.AccessRequestOutcome{types.AccessRequestOutcomeCancelled}})))

		dataSource := suite.createdDataSource.Id
		suite.ElementsMatch([]string{first.Id, second.Id, third.Id}, suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search, Datasource: &dataSource})))

		unknown := uuid.NewString()
		suite.Empty(suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search, Datasource: &unknown})))
	})

	suite.Run("List filter by assignees", func() {
		details, err := client.GetAccessRequest(ctx, first.Id)
		suite.Require().NoError(err)

		var assigneeIds []string

		for _, assignee := range details.ImplementationAssignees {
			if assignee == nil {
				continue
			}

			if user, ok := (*assignee).(*types.AccessRequestDetailsImplementationAssigneesUser); ok {
				assigneeIds = append(assigneeIds, user.Id)
			}
		}

		suite.Require().NotEmpty(assigneeIds, "Expected a user assignee on the first request")

		search := prefix
		assigned := suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search, Assignees: assigneeIds[:1]}))
		suite.Contains(assigned, first.Id)

		notAssigned := suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search, Assignees: []string{uuid.NewString()}}))
		suite.Empty(notAssigned)

		beneficiary := suite.listAccessRequestIds(services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search, Assignees: []string{suite.createdUser.Id}}))
		suite.Empty(beneficiary, "The beneficiary is not an assignee")
	})

	suite.Run("List order and pages", func() {
		search := prefix
		filter := services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{Search: &search})
		asc, desc := types.SortAsc, types.SortDesc

		ascIds := suite.listAccessRequestIds(filter, services.WithAccessRequestListOrder(types.AccessRequestOrderByInput{Name: &asc}))
		descIds := suite.listAccessRequestIds(filter, services.WithAccessRequestListOrder(types.AccessRequestOrderByInput{Name: &desc}))
		suite.Equal([]string{first.Id, second.Id, third.Id}, ascIds)
		suite.Equal([]string{third.Id, second.Id, first.Id}, descIds)

		const limit = 1

		assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.AccessRequestDetails], error) {
				return client.ListAccessRequestsPage(ctx, types.PageRequest{After: after, Limit: limit}, filter, services.WithAccessRequestListOrder(types.AccessRequestOrderByInput{Name: &asc}))
			},
			client.ListAccessRequests(ctx, filter, services.WithAccessRequestListOrder(types.AccessRequestOrderByInput{Name: &asc})),
			func(item *types.AccessRequestDetails) string { return item.Id },
		)
	})

	suite.Run("What list", func() {
		const limit = 1

		// whatKeys pages through the WHAT list and returns a key per item, checking the outcome and permissions on the way.
		whatKeys := func(id string) []string {
			return assertPagesMatchIterator(&suite.Suite, limit,
				func(after *string) (types.Page[types.AccessRequestWhatItem], error) {
					return client.GetAccessRequestWhatListPage(ctx, id, types.PageRequest{After: after, Limit: limit})
				},
				client.GetAccessRequestWhatList(ctx, id),
				func(item *types.AccessRequestWhatItem) string {
					if suite.NotNil(item.Outcome, "Every WHAT item has an outcome") {
						suite.T().Logf("WHAT item outcome: %s", *item.Outcome)
					}

					if item.DataObject != nil {
						suite.Equal([]string{"SELECT"}, item.DataObject.Permissions)

						return "do:" + item.DataObject.DataObject.Id
					}

					if item.AccessControl != nil {
						if ac, ok := (*item.AccessControl).(*types.AccessRequestWhatItemAccessControl); ok {
							return "ac:" + ac.Id
						}
					}

					return "unknown"
				},
			)
		}

		suite.Equal([]string{"do:" + suite.dataObjectId}, whatKeys(first.Id))
		suite.Equal([]string{"ac:" + grant.Id}, whatKeys(third.Id))
	})

	suite.Run("User list", func() {
		users := slices.Collect(func(yield func(*types.User) bool) {
			for user, err := range client.GetAccessRequestUserList(ctx, first.Id) {
				suite.Require().NoError(err)

				if !yield(user) {
					return
				}
			}
		})
		suite.Require().Len(users, 1)
		suite.Equal(suite.createdUser.Id, users[0].Id)

		found := slices.Collect(func(yield func(*types.User) bool) {
			for user, err := range client.GetAccessRequestUserList(ctx, first.Id, services.WithAccessRequestUserListSearch(suite.createdUser.Name)) {
				suite.Require().NoError(err)

				if !yield(user) {
					return
				}
			}
		})
		suite.Len(found, 1)

		// Two more beneficiaries with names that sort after the first one, to show paging and order.
		userA := suite.createUser(prefix + " user a")
		userB := suite.createUser(prefix + " user b")
		many := suite.createAccessRequest(prefix+" many users", types.AccessRequestWhoInput{Users: []string{userB.Id, userA.Id}}, nil, dataObject)

		const limit = 1

		keys := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.User], error) {
				return client.GetAccessRequestUserListPage(ctx, many.Id, types.PageRequest{After: after, Limit: limit})
			},
			client.GetAccessRequestUserList(ctx, many.Id),
			func(item *types.User) string { return item.Id },
		)
		suite.Equal([]string{userA.Id, userB.Id}, keys, "Expected the users ordered by name")

		none := client.GetAccessRequestUserList(ctx, first.Id, services.WithAccessRequestUserListSearch(uuid.NewString()))
		for _, err := range none {
			suite.Require().NoError(err)
			suite.Fail("Search should not match any user")
		}
	})

	suite.Run("Access control list", func() {
		const limit = 1

		keys := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.AccessControlSummary], error) {
				return client.GetAccessRequestAccessControlListPage(ctx, second.Id, types.PageRequest{After: after, Limit: limit})
			},
			client.GetAccessRequestAccessControlList(ctx, second.Id),
			func(item *types.AccessControlSummary) string { return item.Id },
		)
		suite.Equal([]string{grant.Id, other.Id}, keys, "Expected the access controls ordered by name")

		ids := func(ops ...func(*services.AccessRequestAccessControlListOptions)) []string {
			var out []string

			for item, err := range client.GetAccessRequestAccessControlList(ctx, second.Id, ops...) {
				suite.Require().NoError(err)

				out = append(out, item.Id)
			}

			return out
		}

		suite.Equal([]string{other.Id}, ids(services.WithAccessRequestAccessControlListSearch("b other")))
		suite.Equal([]string{grant.Id, other.Id}, ids(services.WithAccessRequestAccessControlListFilter(&types.AccessRequestAccessControlListFilterInput{Actions: []types.AccessControlAction{types.AccessControlActionGrant}})))
		// The instance cannot create groups here (GroupEditing is off), so the group case is covered offline.
		suite.Empty(ids(services.WithAccessRequestAccessControlListFilter(&types.AccessRequestAccessControlListFilterInput{Actions: []types.AccessControlAction{types.AccessControlActionGroup}})))
	})
}

// The tests below run offline, against canned answers.

func stubAccessRequestClient(data string) (*services.AccessRequestClient, *fakeGraphQLClient) {
	fake := &fakeGraphQLClient{data: data}

	return services.NewAccessRequestClient(fake), fake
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
	client, fake := stubAccessRequestClient(`{"accessRequests":{"__typename":"AccessRequestConnection","pageInfo":{"hasNextPage":false},"edges":[{"cursor":"c1","node":{"id":"ar1"}}]}}`)

	createdBy := "u1"
	name := types.SortDesc
	page, err := client.ListAccessRequestsPage(t.Context(), types.PageRequest{Limit: 5},
		services.WithAccessRequestListFilter(&types.AccessRequestFilterInput{CreatedBy: &createdBy, Assignees: []string{"u2"}, States: []types.AccessRequestStatus{types.AccessRequestStatusClosed}}),
		services.WithAccessRequestListOrder(types.AccessRequestOrderByInput{Name: &name}))
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, "ar1", page.Items[0].Id)
	assert.Nil(t, page.NextCursor, "Last page has no cursor")

	assert.EqualValues(t, 5, fake.variables["limit"])
	assert.Equal(t, map[string]any{"createdBy": "u1", "assignees": []any{"u2"}, "states": []any{"Closed"}}, fake.variables["filter"])
	assert.Equal(t, []any{map[string]any{"name": "Desc"}}, fake.variables["order"])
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
	client, fake := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","accessControlList":{"__typename":"AccessControlConnection",
		"pageInfo":{"hasNextPage":true},"edges":[{"cursor":"c1","node":{"id":"g1","name":"A group","action":"Group","state":"Active"}}]}}}`)

	page, err := client.GetAccessRequestAccessControlListPage(t.Context(), "ar1", types.PageRequest{Limit: 1},
		services.WithAccessRequestAccessControlListSearch("group"),
		services.WithAccessRequestAccessControlListFilter(&types.AccessRequestAccessControlListFilterInput{Actions: []types.AccessControlAction{types.AccessControlActionGroup}}))
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, types.AccessControlActionGroup, page.Items[0].Action)
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "c1", *page.NextCursor)

	assert.Equal(t, "group", fake.variables["search"])
	assert.Equal(t, map[string]any{"actions": []any{"Group"}}, fake.variables["filter"])
}

func TestAccessRequestUserListLastPage(t *testing.T) {
	client, fake := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","userList":{"__typename":"UserConnection",
		"pageInfo":{"hasNextPage":false},"edges":[{"cursor":"c1","node":{"id":"u1","name":"Ann"}}]}}}`)

	page, err := client.GetAccessRequestUserListPage(t.Context(), "ar1", types.PageRequest{}, services.WithAccessRequestUserListSearch("an"))
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Nil(t, page.NextCursor)
	assert.Equal(t, "an", fake.variables["search"])
}

func TestAccessRequestWhatListLastPage(t *testing.T) {
	client, fake := stubAccessRequestClient(`{"accessRequest":{"__typename":"AccessRequest","whatList":{"__typename":"AccessRequestWhatItemConnection",
		"pageInfo":{"hasNextPage":false},"edges":[
		{"cursor":"c1","node":{"outcome":"Implemented","dataObject":{"permissions":["SELECT"],"dataObject":{"id":"do1"}},"accessControl":null}},
		{"cursor":"c2","node":{"outcome":"None","dataObject":null,"accessControl":{"__typename":"AccessControl","id":"ac1","name":"AC","action":"Grant","state":"Active"}}},
		{"cursor":"c3","node":{"outcome":"None","dataObject":null,"accessControl":{"__typename":"PermissionDeniedError","message":"no access"}}}]}}}`)

	search := "ac"
	page, err := client.GetAccessRequestWhatListPage(t.Context(), "ar1", types.PageRequest{},
		services.WithAccessRequestWhatListFilter(&types.AccessRequestWhatItemFilterByInput{Search: &search}))
	require.NoError(t, err)
	require.Len(t, page.Items, 3)
	assert.Nil(t, page.NextCursor)
	assert.Equal(t, map[string]any{"search": "ac"}, fake.variables["filter"])

	require.NotNil(t, page.Items[0].DataObject)
	assert.Nil(t, page.Items[0].AccessControl)
	assert.Equal(t, []string{"SELECT"}, page.Items[0].DataObject.Permissions)

	require.NotNil(t, page.Items[1].AccessControl)

	ac, ok := (*page.Items[1].AccessControl).(*types.AccessRequestWhatItemAccessControl)
	require.True(t, ok)
	assert.Equal(t, "ac1", ac.Id)

	require.NotNil(t, page.Items[2].AccessControl)

	denied, ok := (*page.Items[2].AccessControl).(*types.AccessRequestWhatItemAccessControlPermissionDeniedError)
	require.True(t, ok)
	assert.Equal(t, "no access", denied.Message)
}

// accessRequestPage is what the tests below check of a page, whatever its item type.
type accessRequestPage struct {
	items      int
	nextCursor *string
}

func toAccessRequestPage[T any](page types.Page[T], err error) (accessRequestPage, error) {
	return accessRequestPage{items: len(page.Items), nextCursor: page.NextCursor}, err
}

// accessRequestLists are the four list reads, with the answer that wraps the given connection fields.
var accessRequestLists = map[string]struct {
	getPage func(ctx context.Context, client *services.AccessRequestClient, request types.PageRequest) (accessRequestPage, error)
	answer  func(connection string) string
}{
	"accessRequests": {
		getPage: func(ctx context.Context, client *services.AccessRequestClient, request types.PageRequest) (accessRequestPage, error) {
			return toAccessRequestPage(client.ListAccessRequestsPage(ctx, request))
		},
		answer: func(connection string) string {
			return `{"accessRequests":{"__typename":"AccessRequestConnection",` + connection + `}}`
		},
	},
	"whatList": {
		getPage: func(ctx context.Context, client *services.AccessRequestClient, request types.PageRequest) (accessRequestPage, error) {
			return toAccessRequestPage(client.GetAccessRequestWhatListPage(ctx, "ar1", request))
		},
		answer: func(connection string) string {
			return `{"accessRequest":{"__typename":"AccessRequest","whatList":{"__typename":"AccessRequestWhatItemConnection",` + connection + `}}}`
		},
	},
	"userList": {
		getPage: func(ctx context.Context, client *services.AccessRequestClient, request types.PageRequest) (accessRequestPage, error) {
			return toAccessRequestPage(client.GetAccessRequestUserListPage(ctx, "ar1", request))
		},
		answer: func(connection string) string {
			return `{"accessRequest":{"__typename":"AccessRequest","userList":{"__typename":"UserConnection",` + connection + `}}}`
		},
	},
	"accessControlList": {
		getPage: func(ctx context.Context, client *services.AccessRequestClient, request types.PageRequest) (accessRequestPage, error) {
			return toAccessRequestPage(client.GetAccessRequestAccessControlListPage(ctx, "ar1", request))
		},
		answer: func(connection string) string {
			return `{"accessRequest":{"__typename":"AccessRequest","accessControlList":{"__typename":"AccessControlConnection",` + connection + `}}}`
		},
	},
}

func TestAccessRequestListsForwardCursorAndLimit(t *testing.T) {
	for name, list := range accessRequestLists {
		t.Run(name, func(t *testing.T) {
			client, fake := stubAccessRequestClient(list.answer(`"pageInfo":{"hasNextPage":true},"edges":[{"cursor":"c1","node":{}}]`))

			after := "c0"
			page, err := list.getPage(t.Context(), client, types.PageRequest{After: &after, Limit: 1})
			require.NoError(t, err)
			require.NotNil(t, page.nextCursor)
			assert.Equal(t, "c1", *page.nextCursor)

			assert.Equal(t, "c0", fake.variables["after"])
			assert.EqualValues(t, 1, fake.variables["limit"])
		})
	}
}

func TestAccessRequestListsSkipNullNodes(t *testing.T) {
	for name, list := range accessRequestLists {
		t.Run(name, func(t *testing.T) {
			client, _ := stubAccessRequestClient(list.answer(`"pageInfo":{"hasNextPage":true},"edges":[{"cursor":"c1","node":{}},{"cursor":"c2","node":null}]`))

			page, err := list.getPage(t.Context(), client, types.PageRequest{})
			require.NoError(t, err)
			assert.Equal(t, 1, page.items)
			require.NotNil(t, page.nextCursor)
			assert.Equal(t, "c2", *page.nextCursor, "The cursor of a null node still counts")
		})
	}
}

func TestAccessRequestReadsWrapClientErrors(t *testing.T) {
	client := services.NewAccessRequestClient(&fakeGraphQLClient{err: errTransport})

	t.Run("accessRequest", func(t *testing.T) {
		_, err := client.GetAccessRequest(t.Context(), "ar1")
		assertClientError(t, err)
	})

	for name, list := range accessRequestLists {
		t.Run(name, func(t *testing.T) {
			_, err := list.getPage(t.Context(), client, types.PageRequest{})
			assertClientError(t, err)
		})
	}
}
