package services_test

import (
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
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
