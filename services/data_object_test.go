package services_test

import (
	"encoding/json"
	"os"
	"sort"
	"testing"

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

type DataObjectServiceTestSuite struct {
	suite.Suite

	sdkClient         *sdk.CollibraClient
	createdDataSource *schema.DataSource
	dataObjectClient  *services.DataObjectClient
}

func (suite *DataObjectServiceTestSuite) SetupSuite() {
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

	dataObjectClient := sdkClient.DataObject()
	suite.dataObjectClient = dataObjectClient
	suite.Require().NotNil(suite.dataObjectClient, "Failed to create Data Object client")
}

func importDataObjects(suite *suite.Suite, sdkClient *sdk.CollibraClient, dataSourceId string) {
	dataObjectsJson, err := os.ReadFile("testdata/test_data_objects.json")
	suite.Require().NoError(err, "Failed to read data objects file")
	var dataObjects []schema.DataObjectImport

	err = json.Unmarshal(dataObjectsJson, &dataObjects)
	suite.Require().NoError(err, "Failed to unmarshal data objects json")

	commands := make([]schema.ImportCommand, 0, len(dataObjects))
	for i := range dataObjects {
		commands = append(commands, schema.ImportCommand{
			UpsertDataObject: &dataObjects[i],
		})
	}

	jobClient := sdkClient.Job()
	importerClient := sdkClient.Importer()
	// import using imported client
	submitObjects(suite, jobClient, importerClient, dataSourceId, "DS", "DataObjectImport", commands)
}

func (suite *DataObjectServiceTestSuite) TearDownSuite() {
	ctx := suite.T().Context()
	err := suite.sdkClient.DataSource().DeleteDataSource(ctx, suite.createdDataSource.Id)
	suite.NoError(err, "Failed to delete data source")
}

func TestDataObjectServiceTestSuite(t *testing.T) {
	suite.Run(t, new(DataObjectServiceTestSuite))
}

func (suite *DataObjectServiceTestSuite) TestDataObjects() {
	ctx := suite.T().Context()
	dataObjectClient := suite.dataObjectClient

	suite.Run("List Data Objects Without Filters", func() {
		response := dataObjectClient.ListDataObjects(ctx)

		var availableDataObjects []string

		for dataObject, err := range response {
			suite.Require().NoError(err, "Error while iterating data objects")
			suite.Require().NotNil(dataObject, "Data object should not be nil")
			availableDataObjects = append(availableDataObjects, dataObject.FullName)
		}

		// Verify that at least 5 data objects imported in setup are present
		suite.GreaterOrEqual(len(availableDataObjects), 5, "Listed data objects count is less than expected")
	})

	suite.Run("List Data Objects With Data Source Filter and Asc Order", func() {
		expectedFullNames := []string{"RAITO_DBT", "RAITO_DBT.DEFAULT", "RAITO_DBT.DEFAULT.CUSTOMER", "RAITO_DBT.DEFAULT.CUSTOMER.LASTNAME", "RAITO_DBT.DEFAULT.CUSTOMER.FIRSTNAME"}
		sortingOrder := schema.SortAsc

		response := dataObjectClient.ListDataObjects(ctx, services.WithDataObjectListFilter(&schema.DataObjectFilterInput{
			DataSources: []string{suite.createdDataSource.Id},
		}), services.WithDataObjectListOrder(schema.DataObjectOrderByInput{
			FullName: &sortingOrder,
		}))
		fullNamesList := make([]string, 0)

		for dataObject, err := range response {
			suite.Require().NoError(err, "Error while iterating data objects")
			suite.Require().NotNil(dataObject, "Data object should not be nil")
			fullNamesList = append(fullNamesList, dataObject.FullName)
		}

		suite.Len(expectedFullNames, len(fullNamesList), "Number of data objects does not match expected")

		for _, expected := range expectedFullNames {
			suite.Contains(fullNamesList, expected, "Data object name %s not found", expected)
		}

		// Verify ascending order
		suite.True(sort.StringsAreSorted(fullNamesList), "Names should be sorted in ascending order")
	})

	suite.Run("List Data Objects Page By Page", func() {
		const limit = 1

		sortingOrder := schema.SortAsc
		ops := []func(*services.DataObjectListOptions){
			services.WithDataObjectListFilter(&schema.DataObjectFilterInput{
				DataSources: []string{suite.createdDataSource.Id},
			}),
			services.WithDataObjectListOrder(schema.DataObjectOrderByInput{
				FullName: &sortingOrder,
			}),
		}

		fullNames := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.DataObject], error) {
				return dataObjectClient.ListDataObjectsPage(ctx, types.PageRequest{After: after, Limit: limit}, ops...)
			},
			dataObjectClient.ListDataObjects(ctx, ops...),
			func(dataObject *types.DataObject) string { return dataObject.FullName },
		)

		// The data source holds the 5 data objects imported in setup.
		suite.Len(fullNames, 5, "Expected the data objects imported in setup")
		suite.True(sort.StringsAreSorted(fullNames), "Pages should keep the requested ascending order")
	})

	suite.Run("Get Data Object By Name Then By Id And Compare Details", func() {
		dataObjectName := "RAITO_DBT.DEFAULT"

		dataObject, err := dataObjectClient.GetDataObjectIdByName(ctx, dataObjectName, suite.createdDataSource.Id, services.WithDataObjectByExternalIdIncludeDataSource())
		suite.Require().NoError(err, "Failed to get data object by name")
		suite.NotNil(dataObject, "Data object should not be nil")

		dataObjectDetails, err := dataObjectClient.GetDataObject(ctx, dataObject)
		suite.Require().NoError(err, "Failed to get data object details")
		suite.NotNil(dataObjectDetails, "Data object details should not be nil")

		suite.Equal(dataObjectName, dataObjectDetails.FullName, "Data object name should match")
		suite.Equal(suite.createdDataSource.Id, dataObjectDetails.DataSource.Id, "Data source ID should match")
	})
}

func (suite *DataObjectServiceTestSuite) TestGetDataObjectAccessListNotFound() {
	ctx := suite.T().Context()

	var gotErr error
	for _, err := range suite.dataObjectClient.GetDataObjectAccessList(ctx, "non-existent-id") {
		gotErr = err
	}

	suite.Require().Error(gotErr)
	var notFoundErr *types.ErrNotFound
	suite.Require().ErrorAs(gotErr, &notFoundErr)
}

func (suite *DataObjectServiceTestSuite) TestGetDataObjectIdByNameErrors() {
	ctx := suite.T().Context()

	suite.Run("non-existent fullname returns not-found error", func() {
		_, err := suite.dataObjectClient.GetDataObjectIdByName(ctx, "NON.EXISTENT.NAME", suite.createdDataSource.Id)
		suite.Require().Error(err)
		suite.Require().ErrorContains(err, "expected 1 data object but got 0")
	})

	suite.Run("non-existent data source ID returns ErrNotFound", func() {
		_, err := suite.dataObjectClient.GetDataObjectIdByName(ctx, "RAITO_DBT.DEFAULT.CUSTOMER", "non-existent-id")
		suite.Require().Error(err)
		var notFoundErr *types.ErrNotFound
		suite.Require().ErrorAs(err, &notFoundErr)
	})
}

func (suite *DataObjectServiceTestSuite) TestSetDataObjectCatalogSystem() {
	ctx := suite.T().Context()
	anchorType := "database"

	metadata := readDataSourceMetadata(&suite.Suite)
	metadata.CatalogSystemDataObjectType = &anchorType
	setDataSourceMetadata(&suite.Suite, suite.sdkClient.DataSource(), suite.createdDataSource.Id, &metadata)

	anchorId, err := suite.dataObjectClient.GetDataObjectIdByName(ctx, "RAITO_DBT", suite.createdDataSource.Id)
	suite.Require().NoError(err, "Failed to find the catalog anchor data object")

	suite.Run("assigns and clears the catalog system", func() {
		catalogSystemId := uuid.New()

		assigned, err := suite.dataObjectClient.SetDataObjectCatalogSystem(ctx, anchorId, &catalogSystemId)
		suite.Require().NoError(err, "Failed to assign catalog system")
		suite.Require().NotNil(assigned.AssignedCatalogSystemId)
		suite.Equal(catalogSystemId, *assigned.AssignedCatalogSystemId)

		fetched, err := suite.dataObjectClient.GetDataObject(ctx, anchorId)
		suite.Require().NoError(err)
		suite.Require().NotNil(fetched.AssignedCatalogSystemId)
		suite.Equal(catalogSystemId, *fetched.AssignedCatalogSystemId)

		cleared, err := suite.dataObjectClient.SetDataObjectCatalogSystem(ctx, anchorId, nil)
		suite.Require().NoError(err, "Failed to clear catalog system")
		suite.Nil(cleared.AssignedCatalogSystemId)
	})

	suite.Run("rejects a data object that is not the catalog anchor", func() {
		nonAnchorId, err := suite.dataObjectClient.GetDataObjectIdByName(ctx, "RAITO_DBT.DEFAULT", suite.createdDataSource.Id)
		suite.Require().NoError(err)

		catalogSystemId := uuid.New()
		_, err = suite.dataObjectClient.SetDataObjectCatalogSystem(ctx, nonAnchorId, &catalogSystemId)
		suite.Require().Error(err)
		var invalidInput *types.ErrInvalidInput
		suite.Require().ErrorAs(err, &invalidInput)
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

	t.Run("a nil filter sends none", func(t *testing.T) {
		client, fake := newDataObjectFakeClient(`{"dataObject":{"distinctAccess":{"__typename":"GroupedDataAccessReturnItemConnection","limitedCount":"0"}}}`)

		count, err := client.GetDataObjectAccessCount(ctx, "do-1", nil)

		require.NoError(t, err)
		assert.Equal(t, "0", count)
		assert.NotContains(t, fake.variables, "filter")
	})

	t.Run("no count returned is an error", func(t *testing.T) {
		client, _ := newDataObjectFakeClient(`{"dataObject":{"distinctAccess":{"__typename":"GroupedDataAccessReturnItemConnection","limitedCount":null}}}`)

		count, err := client.GetDataObjectAccessCount(ctx, "do-1", nil)

		require.ErrorIs(t, err, types.ErrNoAccessCount)
		assert.Empty(t, count)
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
