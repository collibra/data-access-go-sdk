package services_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/Khan/genqlient/graphql"
	sdk "github.com/collibra/data-access-go-sdk"
	"github.com/collibra/data-access-go-sdk/internal/schema"
	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
	"github.com/collibra/data-access-go-sdk/utils"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/vektah/gqlparser/v2/gqlerror"
)

type AccessControlServiceTestSuite struct {
	suite.Suite

	sdkClient         *sdk.CollibraClient
	createdDataSource *schema.DataSource
	createdUser       *schema.User
}

func createTestAccessControl(suite *AccessControlServiceTestSuite, accessControlClient *services.AccessControlClient, createdUser *schema.User, name *string, action *schema.AccessControlAction, dataSourceId *string) (*schema.AccessControl, error) {
	ctx := suite.T().Context()

	fullNames := []string{"RAITO_DBT.DEFAULT.CUSTOMER.FIRSTNAME", "RAITO_DBT.DEFAULT.CUSTOMER.LASTNAME"}
	selectPermission := "SELECT"
	whatDataObjects := schema.AccessControlWhatInputDO{
		Permissions: []*string{&selectPermission},
		DataObjectByName: []schema.AccessControlWhatDoByNameInput{
			{
				DataSource: *dataSourceId,
				FullName:   fullNames[0],
			},
			{
				DataSource: *dataSourceId,
				FullName:   fullNames[1],
			},
		},
	}
	accessControl, err := accessControlClient.CreateAccessControl(ctx, schema.AccessControlInput{
		Name:   name,
		Action: action,
		DataSources: []schema.AccessControlDataSourceInput{
			{DataSource: *dataSourceId},
		},
		WhoItems: []schema.WhoItemInput{
			{User: &createdUser.Id},
		},
		WhatDataObjects: []schema.AccessControlWhatInputDO{whatDataObjects},
	})

	return accessControl, err
}

// createAccessControlWithWho creates an access control on the RAITO_DBT.DEFAULT.CUSTOMER data object with the given who items.
func createAccessControlWithWho(suite *AccessControlServiceTestSuite, accessControlClient *services.AccessControlClient, whoItems []schema.WhoItemInput) *schema.AccessControl {
	name := "Test Access Control " + uuid.NewString()
	action := schema.AccessControlActionGrant
	dataSource := suite.createdDataSource.Id

	accessControl, err := accessControlClient.CreateAccessControl(suite.T().Context(), schema.AccessControlInput{
		Name:   &name,
		Action: &action,
		DataSources: []schema.AccessControlDataSourceInput{
			{DataSource: dataSource},
		},
		WhoItems: whoItems,
		WhatDataObjects: []schema.AccessControlWhatInputDO{{
			DataObjectByName: []schema.AccessControlWhatDoByNameInput{
				{DataSource: dataSource, FullName: "RAITO_DBT.DEFAULT.CUSTOMER"},
			},
		}},
	})
	suite.Require().NoError(err, "Failed to create access control")
	suite.Require().NotNil(accessControl, "Created access control is nil")

	return accessControl
}

func whoItemKey(who *types.AccessWhoItem) string {
	typename := ""
	if t := who.Item.GetTypename(); t != nil {
		typename = *t
	}

	if item, ok := who.Item.(interface{ GetId() string }); ok {
		return typename + ":" + item.GetId()
	}

	return typename
}

func TestAccessControlServiceTestSuite(t *testing.T) {
	suite.Run(t, new(AccessControlServiceTestSuite))
}

func (suite *AccessControlServiceTestSuite) SetupSuite() {
	url, clientOptions := utils.GetEnvConfig(&suite.Suite)
	sdkClient, err := sdk.NewClient(url, clientOptions...)
	suite.Require().NoError(err)
	suite.sdkClient = sdkClient
	// create data source
	dataSourceClient := sdkClient.DataSource()
	suite.Require().NotNil(dataSourceClient, "Failed to create Data Source client")

	dataSource := createDataSource(&suite.Suite, dataSourceClient, nil)
	dataSourceWithMetaData := setDataSourceMetadata(&suite.Suite, dataSourceClient, dataSource.Id, nil)

	suite.createdDataSource = dataSourceWithMetaData
	// import data objects
	importDataObjects(&suite.Suite, sdkClient, suite.createdDataSource.Id)
	// create test user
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

func (suite *AccessControlServiceTestSuite) TearDownSuite() {
	ctx := suite.T().Context()
	err := suite.sdkClient.DataSource().DeleteDataSource(ctx, suite.createdDataSource.Id)
	suite.NoError(err, "Failed to delete data source")
}

func (suite *AccessControlServiceTestSuite) TestAccessControls() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()
	var createdAccessControl *schema.AccessControl
	createdUser := suite.createdUser

	suite.Run("Create Access Control", func() {
		name := "Test Access Control " + uuid.New().String()
		action := schema.AccessControlActionGrant
		accessControl, err := createTestAccessControl(suite, accessControlClient, createdUser, &name, &action, &suite.createdDataSource.Id)
		suite.Require().NoError(err)
		suite.Require().NotNil(accessControl)
		suite.Require().Equal(name, accessControl.Name)
		suite.Require().Equal(action, accessControl.Action)
		suite.Require().Equal(suite.createdDataSource.Id, accessControl.SyncData[0].DataSource.Id)
		// store created access control for further tests
		createdAccessControl = accessControl
	})

	suite.Run("List Access Controls With Filter By Data Source", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}

		filter := &schema.AccessControlFilterInput{
			DataSource: &suite.createdDataSource.Id,
		}
		found := false

		response := accessControlClient.ListAccessControls(ctx, services.WithAccessControlListFilter(filter))
		for accessControl, err := range response {
			suite.Require().NoError(err, "Error listing access controls")

			if accessControl.Id == createdAccessControl.Id {
				suite.Equal(createdAccessControl.Name, accessControl.Name)
				suite.Equal(createdAccessControl.Action, accessControl.Action)

				found = true
				break
			}
		}

		suite.Require().True(found, "Created access control not found in list")
	})

	suite.Run("List Access Controls Page By Page", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}

		// A second access control in the same data source makes sure there is more than one page.
		secondAccessControl := createAccessControlWithWho(suite, accessControlClient, []schema.WhoItemInput{{User: &createdUser.Id}})

		const limit = 1

		filter := services.WithAccessControlListFilter(&schema.AccessControlFilterInput{
			DataSource: &suite.createdDataSource.Id,
		})

		ids := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.AccessControl], error) {
				return accessControlClient.ListAccessControlsPage(ctx, types.PageRequest{After: after, Limit: limit}, filter)
			},
			accessControlClient.ListAccessControls(ctx, filter),
			func(ac *types.AccessControl) string { return ac.Id },
		)

		suite.Contains(ids, createdAccessControl.Id, "Created access control not found in pages")
		suite.Contains(ids, secondAccessControl.Id, "Second access control not found in pages")
	})

	suite.Run("Update Access Control", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}

		newName := "Updated Access Control Name " + uuid.New().String()
		updatedAccessControl, err := accessControlClient.UpdateAccessControl(ctx, createdAccessControl.Id, schema.AccessControlInput{
			Name: &newName,
		})
		suite.Require().NoError(err, "Failed to update access control")
		suite.Require().NotNil(updatedAccessControl, "Updated access control is nil")
		suite.Require().Equal(newName, updatedAccessControl.Name, "Access control name was not updated")
		createdAccessControl = updatedAccessControl
	})

	suite.Run("Deactivate Access Control", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}
		// deactivate access control. Test assumes that created access control is active
		_, err := accessControlClient.DeactivateAccessControl(ctx, createdAccessControl.Id)
		suite.Require().NoError(err, "Failed to deactivate access control")
		// get and verify deactivation
		deactivatedAccessControl, err := accessControlClient.GetAccessControl(ctx, createdAccessControl.Id)
		suite.Require().NoError(err, "Failed to get access control after deactivation")
		suite.Require().NotNil(deactivatedAccessControl, "Deactivated access control is nil")
		suite.Require().Equal(schema.AccessControlStateInactive, deactivatedAccessControl.State, "Access control was not deactivated")
		createdAccessControl = deactivatedAccessControl
	})

	suite.Run("Activate Access Control", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}
		// activate access control back
		_, err := accessControlClient.ActivateAccessControl(ctx, createdAccessControl.Id)
		suite.Require().NoError(err, "Failed to activate access control")
		// get and verify activation
		activatedAccessControl, err := accessControlClient.GetAccessControl(ctx, createdAccessControl.Id)
		suite.Require().NoError(err, "Failed to get access control after activation")
		suite.Require().NotNil(activatedAccessControl, "Activated access control is nil")
		suite.Require().Equal(schema.AccessControlStateActive, activatedAccessControl.State, "Access control was not activated")
		createdAccessControl = activatedAccessControl
	})

	suite.Run("Delete Access Control", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}

		err := accessControlClient.DeleteAccessControl(ctx, createdAccessControl.Id)
		suite.Require().NoError(err, "Failed to delete access control")

		// try to get deleted access control
		deletedAccessControl, err := accessControlClient.GetAccessControl(ctx, createdAccessControl.Id)
		suite.Require().NoError(err, "Expected error when getting deleted access control")
		suite.Require().Equal(schema.AccessControlStateDeleted, deletedAccessControl.State, "Deleted access control should have a 'Deleted' state")
	})
}

func (suite *AccessControlServiceTestSuite) TestDeleteUnexistentAccessControl() {
	ctx := suite.T().Context()
	client := suite.sdkClient.AccessControl()
	nonExistentAccessControlId := uuid.NewString()

	err := client.DeleteAccessControl(ctx, nonExistentAccessControlId)
	suite.Require().Error(err, "Expected error when deleting non-existent access control")
	suite.Require().Contains(err.Error(), "not found", "Error message should indicate that access control was not found")
}

func (suite *AccessControlServiceTestSuite) TestAccessControlsGetWhoList() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()
	name := "Test Access Control " + uuid.New().String()
	action := schema.AccessControlActionGrant
	createdAccessControl, err := createTestAccessControl(suite, accessControlClient, suite.createdUser, &name, &action, &suite.createdDataSource.Id)
	suite.Require().NoError(err)

	createdUser := suite.createdUser

	suite.Run("Get Access Control Who List", func() {
		if createdAccessControl == nil || createdUser == nil {
			suite.T().Skip("Skipping test because createdAccessControl or createdUser is nil")
		}

		response := accessControlClient.GetAccessControlWhoList(ctx, createdAccessControl.Id)
		found := false

		for who, err := range response {
			suite.Require().NoError(err, "Error listing access control who items")

			item := who.GetItem()
			typename := item.GetTypename()
			expectedUserType := "User"
			// Type assert to access the Email field and compare
			if typename != nil && *typename == expectedUserType {
				user := item.(*schema.AccessWhoItemItemUser)
				email := user.Email

				expectedEmail := createdUser.Email
				if email != nil && expectedEmail != nil && *email == *expectedEmail {
					found = true
					break
				}
			}
		}

		suite.Require().True(found, "Expected user %s not found in access control who list", createdUser.Email)
	})

	suite.Run("Get Access Control Who List With Asc Sort Order", func() {
		if createdAccessControl == nil || createdUser == nil {
			suite.T().Skip("Skipping test because createdAccessControl or createdUser is nil")
		}

		sortOrder := schema.SortAsc
		response := accessControlClient.GetAccessControlWhoList(ctx, createdAccessControl.Id, services.WithAccessControlWhoListOrder(schema.AccessControlWhoOrderByInput{
			Name: &sortOrder,
		}))
		availableNames := []string{}

		for who, err := range response {
			suite.Require().NoError(err, "Error listing access control who items")

			item := who.GetItem()
			typename := item.GetTypename()
			expectedUserType := "User"
			// Type assert to access the Name field and collect names
			if typename != nil && *typename == expectedUserType {
				user := item.(*schema.AccessWhoItemItemUser)
				name := user.Name
				availableNames = append(availableNames, name)
			}
		}

		suite.True(sort.StringsAreSorted(availableNames), "Access control who names are not sorted in ascending order")
	})

	suite.Run("Get Access Control Who List Page By Page", func() {
		if createdAccessControl == nil || createdUser == nil {
			suite.T().Skip("Skipping test because createdAccessControl or createdUser is nil")
		}

		// Two who items make sure there is more than one page.
		accessControl := createAccessControlWithWho(suite, accessControlClient, []schema.WhoItemInput{
			{User: &createdUser.Id},
			{AccessControl: &createdAccessControl.Id},
		})

		const limit = 1

		sortOrder := schema.SortAsc
		order := services.WithAccessControlWhoListOrder(schema.AccessControlWhoOrderByInput{Name: &sortOrder})

		keys := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.AccessWhoItem], error) {
				return accessControlClient.GetAccessControlWhoListPage(ctx, accessControl.Id, types.PageRequest{After: after, Limit: limit}, order)
			},
			accessControlClient.GetAccessControlWhoList(ctx, accessControl.Id, order),
			whoItemKey,
		)

		suite.Contains(keys, "User:"+createdUser.Id, "Who user not found in pages")
		suite.Contains(keys, "AccessControl:"+createdAccessControl.Id, "Who access control not found in pages")
	})
}

func (suite *AccessControlServiceTestSuite) TestAccessControlsWhoFilterAndCount() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()
	createdUser := suite.createdUser

	accessControl := createAccessControlWithWho(suite, accessControlClient, []schema.WhoItemInput{{User: &createdUser.Id}})
	suite.T().Cleanup(func() { _ = accessControlClient.DeleteAccessControl(context.Background(), accessControl.Id) })

	// A what access control that has accessControl as who item, so accessControl has exactly one what access control.
	referencing := createAccessControlWithWho(suite, accessControlClient, []schema.WhoItemInput{{AccessControl: &accessControl.Id}})
	suite.T().Cleanup(func() { _ = accessControlClient.DeleteAccessControl(context.Background(), referencing.Id) })

	suite.Run("Who list with targetUser filter", func() {
		filter := &types.AccessControlWhoListFilter{TargetUser: &createdUser.Id}
		keys := []string{}

		for who, err := range accessControlClient.GetAccessControlWhoList(ctx, accessControl.Id, services.WithAccessControlWhoListFilter(filter)) {
			suite.Require().NoError(err)

			keys = append(keys, whoItemKey(who))
		}

		suite.Equal([]string{"User:" + createdUser.Id}, keys)
	})

	suite.Run("Who list with filter matching nothing", func() {
		search := "no-such-who-" + uuid.NewString()
		filter := &types.AccessControlWhoListFilter{Search: &search}
		count := 0

		for _, err := range accessControlClient.GetAccessControlWhoList(ctx, accessControl.Id, services.WithAccessControlWhoListFilter(filter)) {
			suite.Require().NoError(err)

			count++
		}

		suite.Zero(count)
	})

	suite.Run("Who count", func() {
		count, err := accessControlClient.GetAccessControlWhoCount(ctx, accessControl.Id)
		suite.Require().NoError(err)
		suite.Require().NotNil(count.Total)
		suite.Equal(1, *count.Total)
	})

	suite.Run("Who count unpacked for one beneficiary", func() {
		filter := &types.AccessControlWhoListFilter{TargetUser: &createdUser.Id}
		count, err := accessControlClient.GetAccessControlWhoCount(ctx, accessControl.Id,
			services.WithAccessControlWhoCountUnpack(true), services.WithAccessControlWhoCountFilter(filter))
		suite.Require().NoError(err)
		suite.Require().NotNil(count.Total)
		suite.Equal(1, *count.Total)

		other := uuid.NewString()
		count, err = accessControlClient.GetAccessControlWhoCount(ctx, accessControl.Id,
			services.WithAccessControlWhoCountUnpack(true), services.WithAccessControlWhoCountFilter(&types.AccessControlWhoListFilter{TargetUser: &other}))
		suite.Require().NoError(err)
		suite.Require().NotNil(count.Total)
		suite.Zero(*count.Total)
	})

	suite.Run("Who count of unknown access control", func() {
		_, err := accessControlClient.GetAccessControlWhoCount(ctx, uuid.NewString())

		var notFound *types.ErrNotFound
		suite.Require().ErrorAs(err, &notFound)
	})

	suite.Run("What data object count", func() {
		count, err := accessControlClient.GetAccessControlWhatDataObjectCount(ctx, accessControl.Id)
		suite.Require().NoError(err)
		suite.Require().NotNil(count.Total)
		suite.Equal(1, *count.Total)
	})

	suite.Run("What access control count", func() {
		count, err := accessControlClient.GetAccessControlWhatAccessControlCount(ctx, accessControl.Id, nil)
		suite.Require().NoError(err)
		suite.Require().NotNil(count.Total)
		suite.Equal(1, *count.Total)

		search := "no-such-what-" + uuid.NewString()
		count, err = accessControlClient.GetAccessControlWhatAccessControlCount(ctx, accessControl.Id, &types.AccessControlWhatAccessControlFilterInput{Search: &search})
		suite.Require().NoError(err)
		suite.Require().NotNil(count.Total)
		suite.Zero(*count.Total)
	})

	suite.Run("Current permissions", func() {
		permissions, err := accessControlClient.GetCurrentPermissions(ctx, &types.PermissionFilter{})
		suite.Require().NoError(err)
		suite.NotEmpty(permissions)

		all, err := accessControlClient.GetCurrentPermissions(ctx, nil)
		suite.Require().NoError(err)
		suite.NotEmpty(all)

		for _, permission := range permissions {
			suite.NotEmpty(permission.Scope)
			suite.NotEmpty(permission.Action)
		}

		narrowed, err := accessControlClient.GetCurrentPermissions(ctx, &types.PermissionFilter{
			Permissions: []types.PermissionSelection{{Scope: "access_control", Actions: []string{"createGrant"}}},
		})
		suite.Require().NoError(err)
		suite.Require().Len(narrowed, 1)
		suite.Equal("access_control", narrowed[0].Scope)
		suite.Equal("createGrant", narrowed[0].Action)
	})
}

func (suite *AccessControlServiceTestSuite) TestShareWhoListReturnsDataSourceAndRecipient() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()
	name := "Test Share " + uuid.NewString()
	action := schema.AccessControlActionShare
	dataSource := suite.createdDataSource.Id
	recipient := "recipient-" + uuid.NewString()

	share, err := accessControlClient.CreateAccessControl(ctx, schema.AccessControlInput{
		Name:        &name,
		Action:      &action,
		DataSources: []schema.AccessControlDataSourceInput{{DataSource: dataSource}},
		WhoItems:    []schema.WhoItemInput{{DataSource: &dataSource}, {Recipient: &recipient}},
		WhatDataObjects: []schema.AccessControlWhatInputDO{{
			DataObjectByName: []schema.AccessControlWhatDoByNameInput{
				{DataSource: dataSource, FullName: "RAITO_DBT.DEFAULT.CUSTOMER"},
			},
		}},
	})
	suite.Require().NoError(err, "Failed to create share")
	suite.T().Cleanup(func() { _ = accessControlClient.DeleteAccessControl(context.Background(), share.Id) })

	check := func(items []*types.AccessWhoItem) {
		var gotDataSource *schema.AccessWhoItemItemDataSource

		var gotRecipient *schema.AccessWhoItemItemDataShareRecipient

		for _, who := range items {
			switch item := who.Item.(type) {
			case *schema.AccessWhoItemItemDataSource:
				gotDataSource = item
			case *schema.AccessWhoItemItemDataShareRecipient:
				gotRecipient = item
			}
		}

		suite.Require().NotNil(gotDataSource, "data source who item missing")
		suite.Equal(dataSource, gotDataSource.Id)
		suite.NotEmpty(gotDataSource.Name)
		suite.NotEmpty(gotDataSource.DataSourceType)
		suite.Require().NotNil(gotRecipient, "recipient who item missing")
		suite.Equal(recipient, gotRecipient.Id)
	}

	suite.Run("List", func() {
		items := []*types.AccessWhoItem{}

		for who, err := range accessControlClient.GetAccessControlWhoList(ctx, share.Id) {
			suite.Require().NoError(err)

			items = append(items, who)
		}

		check(items)
	})

	suite.Run("Page", func() {
		page, err := accessControlClient.GetAccessControlWhoListPage(ctx, share.Id, types.PageRequest{Limit: 50})
		suite.Require().NoError(err)

		check(page.Items)
	})
}

func (suite *AccessControlServiceTestSuite) TestAccessControlsGetWhatDataObjectList() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()
	name := "Test Access Control " + uuid.New().String()
	action := schema.AccessControlActionGrant
	createdAccessControl, err := createTestAccessControl(suite, accessControlClient, suite.createdUser, &name, &action, &suite.createdDataSource.Id)
	suite.Require().NoError(err)

	suite.Run("Get Access Control What Data Object List", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}

		response := accessControlClient.GetAccessControlWhatDataObjectList(ctx, createdAccessControl.Id)
		found := false

		for what, err := range response {
			suite.Require().NoError(err, "Error listing access control what data objects")

			if what.DataObject.FullName == "RAITO_DBT.DEFAULT.CUSTOMER.LASTNAME" {
				found = true
				break
			}
		}

		suite.Require().True(found, "Expected data object RAITO_DBT.DEFAULT.CUSTOMER.LASTNAME not found in access control what list")
	})

	suite.Run("Get Access Control What Data Object List With Desc Sort Order", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}

		sortOrder := schema.SortDesc
		response := accessControlClient.GetAccessControlWhatDataObjectList(ctx, createdAccessControl.Id, services.WithAccessControlWhatListOrder(schema.AccessWhatOrderByInput{
			Name: &sortOrder,
		}))

		availableItems := []string{}

		for what, err := range response {
			suite.Require().NoError(err, "Error listing access control what data objects")

			availableItems = append(availableItems, what.DataObject.FullName)
		}

		suite.Require().Greater(len(availableItems), 1, "Not enough items to verify descending order")
		suite.True(sort.IsSorted(sort.Reverse(sort.StringSlice(availableItems))), "Data source names are not sorted in descending order")
	})

	suite.Run("Get Access Control What Data Object List Page By Page", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}

		const limit = 1

		sortOrder := schema.SortDesc
		order := services.WithAccessControlWhatListOrder(schema.AccessWhatOrderByInput{Name: &sortOrder})

		fullNames := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.AccessWhatDataObjectItem], error) {
				return accessControlClient.GetAccessControlWhatDataObjectListPage(ctx, createdAccessControl.Id, types.PageRequest{After: after, Limit: limit}, order)
			},
			accessControlClient.GetAccessControlWhatDataObjectList(ctx, createdAccessControl.Id, order),
			func(what *types.AccessWhatDataObjectItem) string { return what.DataObject.FullName },
		)

		// The access control holds the FIRSTNAME and LASTNAME columns.
		suite.Len(fullNames, 2, "Expected both data objects of the access control")
		suite.True(sort.IsSorted(sort.Reverse(sort.StringSlice(fullNames))), "Pages should keep the requested descending order")
	})
}

func (suite *AccessControlServiceTestSuite) TestAccessControlsGetWhatAccessControlList() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()
	name := "Test Access Control " + uuid.New().String()
	action := schema.AccessControlActionGrant
	createdAccessControl, err := createTestAccessControl(suite, accessControlClient, suite.createdUser, &name, &action, &suite.createdDataSource.Id)
	suite.Require().NoError(err)

	suite.Run("Get Access Control What Access Control List", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}
		// create another access control that references the first one in WhatAccessControlList
		name := "Test Access Control for WhatAccessControlList " + uuid.New().String()
		action := schema.AccessControlActionGrant
		dataSource := suite.createdDataSource.Id
		fullName := "RAITO_DBT.DEFAULT.CUSTOMER"
		whatDataObjects := schema.AccessControlWhatInputDO{
			DataObjectByName: []schema.AccessControlWhatDoByNameInput{
				{
					DataSource: dataSource,
					FullName:   fullName,
				},
			},
		}

		accessControlThanRefersExistingOne, err := accessControlClient.CreateAccessControl(ctx, schema.AccessControlInput{
			Name:   &name,
			Action: &action,
			DataSources: []schema.AccessControlDataSourceInput{
				{DataSource: dataSource},
			},
			WhoItems: []schema.WhoItemInput{
				{AccessControl: &createdAccessControl.Id},
			},
			WhatDataObjects: []schema.AccessControlWhatInputDO{whatDataObjects},
		})
		suite.Require().NoError(err, "Failed to create access control referencing another one")
		suite.Require().NotNil(accessControlThanRefersExistingOne, "Created access control is nil")

		response := accessControlClient.GetAccessControlWhatAccessControlList(ctx, createdAccessControl.Id)
		found := false

		for item, err := range response {
			suite.Require().NoError(err, "Error listing access control what data objects")

			if item.AccessControl.Id == accessControlThanRefersExistingOne.Id {
				found = true
				break
			}
		}

		suite.Require().True(found, "Expected access control not found in what access control list")
	})

	suite.Run("Get Access Control What Access Control List Page By Page", func() {
		if createdAccessControl == nil {
			suite.T().Skip("Skipping test because createdAccessControl is nil")
		}

		// Two access controls that have createdAccessControl as who item make sure there is more than one page.
		whoItems := []schema.WhoItemInput{{AccessControl: &createdAccessControl.Id}}
		first := createAccessControlWithWho(suite, accessControlClient, whoItems)
		second := createAccessControlWithWho(suite, accessControlClient, whoItems)

		const limit = 1

		ids := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.AccessWhatAccessControlItem], error) {
				return accessControlClient.GetAccessControlWhatAccessControlListPage(ctx, createdAccessControl.Id, types.PageRequest{After: after, Limit: limit})
			},
			accessControlClient.GetAccessControlWhatAccessControlList(ctx, createdAccessControl.Id),
			func(item *types.AccessWhatAccessControlItem) string { return item.AccessControl.Id },
		)

		suite.Contains(ids, first.Id, "First referencing access control not found in pages")
		suite.Contains(ids, second.Id, "Second referencing access control not found in pages")
	})
}

func (suite *AccessControlServiceTestSuite) TestCreateAccessControlWithWhoAbacRules() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()

	if suite.createdUser == nil {
		suite.T().Skip("Skipping test because createdUser is nil")
	}

	name := "Test Access Control with WHO ABAC " + uuid.New().String()
	action := schema.AccessControlActionGrant
	dataSource := suite.createdDataSource.Id

	emailDomain := "example.com"
	whoAbacRule := schema.WhoAbacRuleInput{
		Id:   new("who-rule1"),
		Type: schema.AccessWhoItemTypeWhogrant,
		Rule: schema.AbacComparisonExpressionInput{
			Comparison: &schema.AbacComparisonExpressionComparisonInput{
				Operator:    schema.AbacComparisonExpressionComparisonOperatorPropertycontains,
				LeftOperand: "email",
				RightOperand: schema.AbacComparisonExpressionOperandInput{
					Literal: &schema.AbacComparisonExpressionLiteral{
						String: &emailDomain,
					},
				},
			},
		},
	}

	accessControl, err := accessControlClient.CreateAccessControl(ctx, schema.AccessControlInput{
		Name:   &name,
		Action: &action,
		DataSources: []schema.AccessControlDataSourceInput{
			{DataSource: dataSource},
		},
		WhatDataObjects: []schema.AccessControlWhatInputDO{
			{DataObjectByName: []schema.AccessControlWhatDoByNameInput{
				{DataSource: dataSource, FullName: "RAITO_DBT.DEFAULT.CUSTOMER"},
			}},
		},
		WhoAbacRules: []*schema.WhoAbacRuleInput{&whoAbacRule},
	})
	suite.Require().NoError(err, "Failed to create access control with WHO ABAC rules")
	suite.Require().NotNil(accessControl, "Created access control is nil")
	suite.Require().Len(accessControl.WhoAbacRules, 1, "Expected 1 WHO ABAC rule")
	suite.Require().Equal("who-rule1", accessControl.WhoAbacRules[0].Id, "WHO ABAC rule ID mismatch")
	suite.Require().Equal(schema.AccessWhoItemTypeWhogrant, accessControl.WhoAbacRules[0].Type, "WHO ABAC rule type mismatch")
}

func (suite *AccessControlServiceTestSuite) TestUpdateAccessControlAbacRules() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()

	name := "Test Access Control for ABAC Update " + uuid.New().String()
	action := schema.AccessControlActionGrant
	createdAccessControl, err := createTestAccessControl(suite, accessControlClient, suite.createdUser, &name, &action, &suite.createdDataSource.Id)
	suite.Require().NoError(err)
	suite.Require().NotNil(createdAccessControl)
	suite.Require().Empty(createdAccessControl.WhatAbacRules, "Expected no WHAT ABAC rules on initial creation")
	suite.Require().Empty(createdAccessControl.WhoAbacRules, "Expected no WHO ABAC rules on initial creation")

	raitoDBTId, err := suite.sdkClient.DataObject().GetDataObjectIdByName(ctx, "RAITO_DBT", suite.createdDataSource.Id)
	suite.Require().NoError(err, "Failed to get RAITO_DBT data object ID")

	stringLiteral := "Stripe"
	whatAbacRule := schema.WhatAbacRuleInput{
		Id:          new("what-rule1"),
		DoTypes:     []string{"schema"},
		Permissions: []string{"READ"},
		Scope:       []string{raitoDBTId},
		Rule: schema.AbacComparisonExpressionInput{
			Comparison: &schema.AbacComparisonExpressionComparisonInput{
				Operator:    schema.AbacComparisonExpressionComparisonOperatorHastag,
				LeftOperand: "source_system",
				RightOperand: schema.AbacComparisonExpressionOperandInput{
					Literal: &schema.AbacComparisonExpressionLiteral{
						String: &stringLiteral,
					},
				},
			},
		},
	}

	emailDomain := "example.com"
	whoAbacRule := schema.WhoAbacRuleInput{
		Id:   new("who-rule1"),
		Type: schema.AccessWhoItemTypeWhogrant,
		Rule: schema.AbacComparisonExpressionInput{
			Comparison: &schema.AbacComparisonExpressionComparisonInput{
				Operator:    schema.AbacComparisonExpressionComparisonOperatorPropertycontains,
				LeftOperand: "email",
				RightOperand: schema.AbacComparisonExpressionOperandInput{
					Literal: &schema.AbacComparisonExpressionLiteral{
						String: &emailDomain,
					},
				},
			},
		},
	}

	updatedAccessControl, err := accessControlClient.UpdateAccessControl(ctx, createdAccessControl.Id, schema.AccessControlInput{
		WhatAbacRules: []*schema.WhatAbacRuleInput{&whatAbacRule},
		WhoAbacRules:  []*schema.WhoAbacRuleInput{&whoAbacRule},
	})
	suite.Require().NoError(err, "Failed to update access control with ABAC rules")
	suite.Require().NotNil(updatedAccessControl, "Updated access control is nil")

	suite.Require().Len(updatedAccessControl.WhatAbacRules, 1, "Expected 1 WHAT ABAC rule after update")
	suite.Require().Equal("what-rule1", updatedAccessControl.WhatAbacRules[0].Id, "WHAT ABAC rule ID mismatch")
	suite.Require().Equal([]string{"schema"}, updatedAccessControl.WhatAbacRules[0].DoTypes, "WHAT ABAC rule doTypes mismatch")

	suite.Require().Len(updatedAccessControl.WhoAbacRules, 1, "Expected 1 WHO ABAC rule after update")
	suite.Require().Equal("who-rule1", updatedAccessControl.WhoAbacRules[0].Id, "WHO ABAC rule ID mismatch")
	suite.Require().Equal(schema.AccessWhoItemTypeWhogrant, updatedAccessControl.WhoAbacRules[0].Type, "WHO ABAC rule type mismatch")
}

func (suite *AccessControlServiceTestSuite) TestGetAccessControlABACWhatScope() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()
	createdUser := suite.createdUser

	if createdUser == nil {
		suite.T().Skip("Skipping test because createdUser is nil")
	}

	// RAITO_DBT (database) contains RAITO_DBT.DEFAULT (schema) which has tag source_system=Stripe
	raitoDBTId, err := suite.sdkClient.DataObject().GetDataObjectIdByName(ctx, "RAITO_DBT", suite.createdDataSource.Id)
	suite.Require().NoError(err, "Failed to get RAITO_DBT data object ID")

	name := "Test Access Control for WhatAccessControlList " + uuid.New().String()
	action := schema.AccessControlActionGrant
	dataSource := suite.createdDataSource.Id

	stringLiteral := "Stripe"
	whatAbacRule := schema.WhatAbacRuleInput{
		Id:          new("rule1"),
		DoTypes:     []string{"schema"},
		Permissions: []string{"READ"},
		Scope:       []string{raitoDBTId},
		Rule: schema.AbacComparisonExpressionInput{
			Comparison: &schema.AbacComparisonExpressionComparisonInput{Operator: schema.AbacComparisonExpressionComparisonOperatorHastag,
				LeftOperand: "source_system",
				RightOperand: schema.AbacComparisonExpressionOperandInput{
					Literal: &schema.AbacComparisonExpressionLiteral{
						String: &stringLiteral,
					},
				}},
		},
	}

	accessControl, err := accessControlClient.CreateAccessControl(ctx, schema.AccessControlInput{
		Name:   &name,
		Action: &action,
		DataSources: []schema.AccessControlDataSourceInput{
			{DataSource: dataSource},
		},
		WhoItems: []schema.WhoItemInput{
			{User: &createdUser.Id},
		},
		WhatAbacRules: []*schema.WhatAbacRuleInput{&whatAbacRule},
	})
	suite.Require().NoError(err, "Failed to create access control with ABAC what scope")
	suite.Require().NotNil(accessControl, "Created access control is nil")

	response := accessControlClient.GetAccessControlAbacWhatScope(ctx, accessControl.Id, "rule1")
	found := false

	for item, err := range response {
		suite.Require().NoError(err, "Error listing access control what ABAC rules")

		if item != nil {
			found = true
			break
		}
	}

	suite.Require().True(found, "Expected ABAC what scope not found in access control")

	suite.Run("Get Access Control ABAC What Scope Page By Page", func() {
		const limit = 1

		ids := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.DataObject], error) {
				return accessControlClient.GetAccessControlAbacWhatScopePage(ctx, accessControl.Id, "rule1", types.PageRequest{After: after, Limit: limit})
			},
			accessControlClient.GetAccessControlAbacWhatScope(ctx, accessControl.Id, "rule1"),
			func(dataObject *types.DataObject) string { return dataObject.Id },
		)

		suite.NotEmpty(ids, "Expected data objects in the ABAC what scope")
	})
}

func (suite *AccessControlServiceTestSuite) TestDataObjectAccessList() {
	ctx := suite.T().Context()
	accessControlClient := suite.sdkClient.AccessControl()
	dataObjectClient := suite.sdkClient.DataObject()
	createdUser := suite.createdUser
	suite.Require().NotNil(createdUser, "createdUser must be set up by the suite")

	// distinctAccess only surfaces a user when the granted permission intersects the queried
	// data object type's applicable permissions. Columns have no applicable permissions, so a
	// column's access list is always empty. Grant SELECT (a table permission) on the CUSTOMER
	// table and query the table itself.
	name := "Test Access Control " + uuid.New().String()
	action := schema.AccessControlActionGrant
	selectPermission := "SELECT"
	tableFullName := "RAITO_DBT.DEFAULT.CUSTOMER"
	createdAccessControl, err := accessControlClient.CreateAccessControl(ctx, schema.AccessControlInput{
		Name:   &name,
		Action: &action,
		DataSources: []schema.AccessControlDataSourceInput{
			{DataSource: suite.createdDataSource.Id},
		},
		WhoItems: []schema.WhoItemInput{
			{User: &createdUser.Id},
		},
		WhatDataObjects: []schema.AccessControlWhatInputDO{{
			Permissions: []*string{&selectPermission},
			DataObjectByName: []schema.AccessControlWhatDoByNameInput{
				{DataSource: suite.createdDataSource.Id, FullName: tableFullName},
			},
		}},
	})
	suite.Require().NoError(err)
	suite.Require().NotNil(createdAccessControl)

	tableID, err := dataObjectClient.GetDataObjectIdByName(ctx, tableFullName, suite.createdDataSource.Id)
	suite.Require().NoError(err, "Failed to resolve CUSTOMER table data object id")

	suite.Run("GetDataObjectAccessList returns the granted user and AC", func() {
		response := dataObjectClient.GetDataObjectAccessList(ctx, tableID)
		foundUser := false
		foundAC := false

		for item, err := range response {
			suite.Require().NoError(err, "Error iterating data object access list")
			suite.Require().NotNil(item, "Access item should not be nil")

			if item.User.Id != createdUser.Id {
				continue
			}

			foundUser = true

			for _, ac := range item.NearestAccessControls {
				if ac != nil && ac.Id == createdAccessControl.Id {
					foundAC = true
					break
				}
			}
		}

		suite.Require().True(foundUser, "Expected created user %s in access list of CUSTOMER data object", createdUser.Id)
		suite.Require().True(foundAC, "Expected created AC %s among NearestAccessControls for user %s", createdAccessControl.Id, createdUser.Id)
	})

	suite.Run("GetDataObjectAccessList Page By Page", func() {
		const limit = 1

		userIds := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.GroupedDataAccessReturnItem], error) {
				return dataObjectClient.GetDataObjectAccessListPage(ctx, tableID, types.PageRequest{After: after, Limit: limit})
			},
			dataObjectClient.GetDataObjectAccessList(ctx, tableID),
			func(item *types.GroupedDataAccessReturnItem) string { return item.User.Id },
		)

		suite.Contains(userIds, createdUser.Id, "Expected created user in pages")
	})

	suite.Run("GetUserAccessToDataObject finds granted user", func() {
		item, err := dataObjectClient.GetUserAccessToDataObject(ctx, tableID, createdUser.Id)
		suite.Require().NoError(err)
		suite.Require().NotNil(item, "Expected non-nil access entry for granted user")
		suite.Equal(createdUser.Id, item.User.Id)

		acIDs := make([]string, 0, len(item.NearestAccessControls))
		for _, ac := range item.NearestAccessControls {
			if ac != nil {
				acIDs = append(acIDs, ac.Id)
			}
		}

		suite.Contains(acIDs, createdAccessControl.Id, "Expected created AC in NearestAccessControls")
	})

	suite.Run("GetUserAccessToDataObject returns nil for unrelated user id", func() {
		item, err := dataObjectClient.GetUserAccessToDataObject(ctx, tableID, "nonexistent-user-id-"+uuid.NewString())
		suite.Require().NoError(err)
		suite.Nil(item, "Expected nil for user with no access")
	})
}

// fakeGraphQLClient answers every request with a canned GraphQL data payload (or error)
// and records the variables it was sent, so the count and permission calls can be
// tested without a live Data Access instance.
type fakeGraphQLClient struct {
	data      string
	err       error
	opName    string
	variables map[string]any
}

func (f *fakeGraphQLClient) MakeRequest(_ context.Context, req *graphql.Request, resp *graphql.Response) error {
	raw, err := json.Marshal(req.Variables)
	if err != nil {
		return err
	}

	f.opName = req.OpName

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
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfWho":{"total":3}}}`)

		count, err := client.GetAccessControlWhoCount(ctx, "ac-1")

		require.NoError(t, err)
		require.NotNil(t, count.Total)
		assert.Equal(t, 3, *count.Total)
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
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfDataObjects":{"total":1200}}}`)

		count, err := client.GetAccessControlWhatDataObjectCount(ctx, "ac-1")

		require.NoError(t, err)
		require.NotNil(t, count.Total)
		assert.Equal(t, 1200, *count.Total)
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
		client, fake := newCountClient(`{"accessControl":{"__typename":"AccessControl","numberOfWhatAccessControls":{"total":2}}}`)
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
		assert.Equal(t, []types.ApplicationPermission{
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
