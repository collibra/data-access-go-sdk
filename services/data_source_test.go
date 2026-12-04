package services_test

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"os"
	"slices"
	"strings"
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
)

func containsDataSourceByID(s *suite.Suite, seq iter.Seq2[*schema.DataSource, error], id string) bool {
	for ds, err := range seq {
		s.Require().NoError(err, "Error while listing data sources")
		s.NotNil(ds, "Data source is nil")

		if ds.Id == id {
			return true
		}
	}

	return false
}

func readDataSourceMetadata(suite *suite.Suite) schema.DataSourceMetaDataInput {
	metadataJson, err := os.ReadFile("testdata/test_data_source.json")
	suite.Require().NoError(err, "Failed to read data source metadata file")
	var metadata schema.DataSourceMetaDataInput

	err = json.Unmarshal(metadataJson, &metadata)
	suite.Require().NoError(err, "Failed to unmarshal data source metadata")

	return metadata
}

func createDataSource(suite *suite.Suite, dataSourceClient *services.DataSourceClient, input *schema.DataSourceInput) *schema.DataSource {
	ctx := suite.T().Context()

	if input == nil {
		dataSourceName := "Test Data Source " + uuid.New().String()
		dataSourceDescription := dataSourceName + " Description"
		input = &schema.DataSourceInput{
			Name:        &dataSourceName,
			Description: &dataSourceDescription,
		}
	}

	suite.T().Logf("Creating Data Source %s", *input.Name)

	dataSource, err := dataSourceClient.CreateDataSource(ctx, *input)

	suite.Require().NoErrorf(err, "Failed to create data source with name %q", *input.Name)
	suite.Require().NotNilf(dataSource, "Failed to create data source with name %q", *input.Name)

	return dataSource
}

func setDataSourceMetadata(suite *suite.Suite, dataSourceClient *services.DataSourceClient, dataSourceId string, metadata *schema.DataSourceMetaDataInput) *schema.DataSource {
	ctx := suite.T().Context()
	suite.Require().NotNil(dataSourceId, "dataSourceId is nil")

	if metadata == nil {
		metadataValue := readDataSourceMetadata(suite)
		metadata = &metadataValue
	}

	dataSourceWithMetaData, err := dataSourceClient.SetDataSourceMetadata(ctx, dataSourceId, *metadata)
	suite.Require().NoError(err, "Failed to set data source metadata")
	suite.NotNil(dataSourceWithMetaData, "Data source with metadata is nil")

	return dataSourceWithMetaData
}

type DataSourceServiceTestSuite struct {
	suite.Suite

	dataSourceClient *services.DataSourceClient
	metadata         *schema.DataSourceMetaDataInput
}

func TestDataSourceServiceTestSuite(t *testing.T) {
	suite.Run(t, new(DataSourceServiceTestSuite))
}

func (suite *DataSourceServiceTestSuite) SetupSuite() {
	url, clientOptions := utils.GetEnvConfig(&suite.Suite)
	sdkClient, err := sdk.NewClient(url, clientOptions...)
	suite.Require().NoError(err)

	dataSourceClient := sdkClient.DataSource()
	suite.Require().NotNil(dataSourceClient, "Failed to create Data Source client")
	suite.dataSourceClient = dataSourceClient
	metadata := readDataSourceMetadata(&suite.Suite)
	suite.metadata = &metadata
}

func (suite *DataSourceServiceTestSuite) TestDataSources() {
	ctx := suite.T().Context()
	dataSourceClient := suite.dataSourceClient
	var createdDataSource *schema.DataSource
	var parentDataSource *schema.DataSource
	var newParentDataSource *schema.DataSource

	suite.Run("Create a Data Source With Parent", func() {
		parentDataSource = createDataSource(&suite.Suite, dataSourceClient, nil)

		dataSourceName := "Test Data Source " + uuid.New().String()
		dataSourceDescription := dataSourceName + " Description"
		canRequestAccess := true
		canRequestAccessToTypes := []string{"table", "schema"}
		sampleCronExpression := "0 0 * * *"
		catalogSystemId := uuid.New()
		input := &schema.DataSourceInput{
			Name:                    &dataSourceName,
			Description:             &dataSourceDescription,
			Parent:                  &parentDataSource.Id,
			CanRequestAccess:        &canRequestAccess,
			CanRequestAccessToTypes: canRequestAccessToTypes,
			SyncSchedule: &schema.DataSourceSyncScheduleInput{
				Global:               &sampleCronExpression,
				DataObjectSync:       &sampleCronExpression,
				IdentitySync:         &sampleCronExpression,
				AccessToTargetSync:   &sampleCronExpression,
				AccessFromTargetSync: &sampleCronExpression,
				UsageSync:            &sampleCronExpression,
			},
			CatalogSystemId: &catalogSystemId,
		}

		createdDataSource = createDataSource(&suite.Suite, dataSourceClient, input)
		suite.Equal(dataSourceName, createdDataSource.Name)
		suite.Equal(dataSourceDescription, createdDataSource.Description)
		suite.Require().NotNil(createdDataSource.Parent.Id)
		suite.Equal(parentDataSource.Id, createdDataSource.Parent.Id, "Parent for created Data Source does not match the original input")
	})

	suite.Run("List Data Sources With Data Source List Filter", func() {
		if createdDataSource == nil || parentDataSource == nil {
			suite.T().Log("Skipping List Data Sources With Data Source List Filter as no data sources were created")
			suite.T().SkipNow()
		}

		response := suite.dataSourceClient.ListDataSources(ctx, services.WithDataSourceListFilter(&schema.DataSourceFilterInput{
			Parent: &parentDataSource.Id,
		}))
		suite.Require().True(containsDataSourceByID(&suite.Suite, response, createdDataSource.Id), "Created data source not found in the list")
	})

	suite.Run("List Data Sources", func() {
		if createdDataSource == nil || parentDataSource == nil {
			suite.T().Log("Skipping List Data Sources With Data Source List Search And With Data Source List Order as no data sources were created")
			suite.T().SkipNow()
		}

		response := suite.dataSourceClient.ListDataSources(ctx)
		suite.Require().True(containsDataSourceByID(&suite.Suite, response, createdDataSource.Id), "Created data source not found in the list")
	})

	suite.Run("List Data Sources With Data Source List Search And With Data Source List Order", func() {
		// A token unique to this run limits the search, and therefore the ordering assertion, to the data
		// sources created here. Otherwise the assertion depends on whatever else lives in the environment,
		// which is sorted by the server with a collation that does not match a plain Go string comparison.
		searchToken := "SortTest" + strings.ReplaceAll(uuid.New().String(), "-", "")
		// The names only differ in the first letter following the token, so any collation orders them equally.
		namePrefix := "Test Data Source " + searchToken
		names := []string{namePrefix + "Alpha", namePrefix + "Bravo", namePrefix + "Charlie"}

		for _, name := range names {
			description := name + " Description"
			dataSource := createDataSource(&suite.Suite, dataSourceClient, &schema.DataSourceInput{
				Name:        &name,
				Description: &description,
			})
			suite.T().Cleanup(func() {
				suite.NoErrorf(dataSourceClient.DeleteDataSource(ctx, dataSource.Id), "Failed to delete data source %q", name)
			})
		}

		listOrder := schema.SortDesc
		listOrderInput := schema.DataSourceOrderByInput{
			Name: &listOrder,
		}

		response := suite.dataSourceClient.ListDataSources(ctx,
			services.WithDataSourceListSearch(&searchToken),
			services.WithDataSourceListOrder(listOrderInput),
		)
		availableNames := make([]string, 0, len(names))

		for ds, err := range response {
			suite.Require().NoError(err, "Error while listing data sources with search and order")
			suite.Require().NotNil(ds, "Data source is nil")
			availableNames = append(availableNames, ds.Name)
		}

		expectedNames := slices.Clone(names)
		slices.Reverse(expectedNames)
		suite.Equal(expectedNames, availableNames, "Data sources are not filtered by search and sorted in descending order")
	})

	suite.Run("List Data Sources Page By Page", func() {
		// As above, a token unique to this run limits the list to the data sources created here.
		searchToken := "PageTest" + strings.ReplaceAll(uuid.New().String(), "-", "")
		names := []string{"Test Data Source " + searchToken + "Alpha", "Test Data Source " + searchToken + "Bravo"}

		for _, name := range names {
			dataSource := createDataSource(&suite.Suite, dataSourceClient, &schema.DataSourceInput{Name: &name})
			suite.T().Cleanup(func() {
				suite.NoErrorf(dataSourceClient.DeleteDataSource(ctx, dataSource.Id), "Failed to delete data source %q", name)
			})
		}

		const limit = 1

		ascending := schema.SortAsc
		ops := []func(*services.DataSourceListOptions){
			services.WithDataSourceListSearch(&searchToken),
			services.WithDataSourceListOrder(schema.DataSourceOrderByInput{Name: &ascending}),
		}

		pagedNames := assertPagesMatchIterator(&suite.Suite, limit,
			func(after *string) (types.Page[types.DataSource], error) {
				return suite.dataSourceClient.ListDataSourcesPage(ctx, types.PageRequest{After: after, Limit: limit}, ops...)
			},
			suite.dataSourceClient.ListDataSources(ctx, ops...),
			func(ds *types.DataSource) string { return ds.Name },
		)

		suite.Equal(names, pagedNames, "Pages should hold the searched data sources in ascending order")
	})

	suite.Run("Update Data Source", func() {
		if createdDataSource == nil {
			suite.T().Log("Skipping TestD_UpdateDataSource as no data sources were created")
			suite.T().SkipNow()
		}

		newParentDataSource = createDataSource(&suite.Suite, dataSourceClient, nil)

		dataSourceName := "Test Data Source " + uuid.New().String()
		dataSourceDescription := dataSourceName + " Description"
		canRequestAccess := false
		canRequestAccessToTypes := []string{"schema"}
		sampleCronExpression := "0 0 * * *"
		catalogSystemId := uuid.New()
		input := &schema.DataSourceInput{
			Name:                    &dataSourceName,
			Description:             &dataSourceDescription,
			Parent:                  &newParentDataSource.Id,
			CanRequestAccess:        &canRequestAccess,
			CanRequestAccessToTypes: canRequestAccessToTypes,
			SyncSchedule: &schema.DataSourceSyncScheduleInput{
				Global:               &sampleCronExpression,
				DataObjectSync:       &sampleCronExpression,
				IdentitySync:         &sampleCronExpression,
				AccessToTargetSync:   &sampleCronExpression,
				AccessFromTargetSync: &sampleCronExpression,
				UsageSync:            &sampleCronExpression,
			},
			CatalogSystemId: &catalogSystemId,
		}

		updatedDataSource, err := suite.dataSourceClient.UpdateDataSource(ctx, createdDataSource.Id, *input)
		suite.Require().NoError(err, "Failed to update data source")
		suite.Require().NotNil(updatedDataSource, "Updated data source is nil")
		suite.Equal(*input.Name, updatedDataSource.Name, "Data source name was not updated")
		suite.Equal(dataSourceDescription, updatedDataSource.Description, "Description was not updated")
		suite.Equal(newParentDataSource.Id, updatedDataSource.Parent.Id, "Parent was not updated")
		createdDataSource = updatedDataSource
	})

	suite.Run("Get Data Source", func() {
		if createdDataSource == nil {
			suite.T().Log("Skipping GetDataSource as no data sources were created")
			suite.T().SkipNow()
		}

		retrievedDataSource, err := suite.dataSourceClient.GetDataSource(ctx, createdDataSource.Id)
		suite.Require().NoError(err, "Failed to get data source")
		suite.Require().NotNil(retrievedDataSource, "Retrieved data source is nil")
		suite.Require().Equal(createdDataSource, retrievedDataSource)
	})

	suite.Run("Get Masking Metadata", func() {
		if createdDataSource == nil || suite.metadata == nil {
			suite.T().Log("Skipping TestF_GetMaskingMetadata as no data sources were created or metadata is nil")
			suite.T().SkipNow()
		}

		metadata := suite.metadata
		dataSourceWithMetadata := setDataSourceMetadata(&suite.Suite, dataSourceClient, createdDataSource.Id, metadata)
		suite.Equal(createdDataSource.Id, dataSourceWithMetadata.Id, "Data source ID should match")
	})

	suite.Run("Get Masking Metadata", func() {
		if createdDataSource == nil || suite.metadata == nil {
			suite.T().Log("Skipping TestF_GetMaskingMetadata as no data sources were created or metadata is nil")
			suite.T().SkipNow()
		}

		retrievedMaskingMetaData, err := suite.dataSourceClient.GetMaskingMetadata(suite.T().Context(), createdDataSource.Id)
		suite.Require().NoError(err, "Failed to get masking metadata")
		suite.Require().NotNil(retrievedMaskingMetaData, "Retrieved masking metadata is nil")
		suite.NotEmpty(retrievedMaskingMetaData.MaskTypes, "Mask types should not be empty")
		suite.Equal(*suite.metadata.MaskingMetadata.DefaultMaskExternalName, *retrievedMaskingMetaData.DefaultMaskExternalName, "Default mask external name should match")
	})

	suite.Run("Get Usage Metadata", func() {
		if createdDataSource == nil {
			suite.T().Log("Skipping Get Usage Metadata as no data sources were created")
			suite.T().SkipNow()
		}

		usageMetadata, err := dataSourceClient.GetUsageMetadata(ctx, createdDataSource.Id)
		suite.Require().NoError(err, "Failed to get usage metadata")
		suite.Require().NotNil(usageMetadata, "Retrieved usage metadata is nil")
	})

	suite.Run("Set Sync Configuration Parameter Values", func() {
		if createdDataSource == nil {
			suite.T().Log("Skipping SetSyncConfigurationParameterValues as no data source was created")
			suite.T().SkipNow()
		}

		boolVal := any(true)
		intVal := any(42)
		strVal := any("myTagValue")
		input := types.SyncParameterValuesInput{
			DataSourceId: createdDataSource.Id,
			Values: []types.SyncParameterValueInput{
				{Path: "global.sf-tags", Value: &boolVal},
				{Path: "global.sf-columns", Value: &boolVal},
				{Path: "global.page-size", Value: &intVal},
				{Path: "global.tag-name", Value: &strVal},
			},
		}

		updated, err := dataSourceClient.SetSyncConfigurationParameterValues(ctx, input)
		suite.Require().NoError(err, "Failed to set sync configuration parameter values")
		suite.Require().NotNil(updated, "Updated data source is nil")
		suite.Equal(createdDataSource.Id, updated.Id)
	})

	suite.Run("Trigger Data Source Agent Sync", func() {
		if createdDataSource == nil {
			suite.T().Log("Skipping TriggerDataSourceAgentSync as no data source was created")
			suite.T().SkipNow()
		}

		request := types.DataSourceSyncRequest{
			DataSourceId:             createdDataSource.Id,
			DataObjectSync:           true,
			DataAccessFromTargetSync: false,
			DataAccessToTargetSync:   false,
			IdentitySync:             false,
			DataUsageSync:            false,
		}

		result, err := dataSourceClient.TriggerDataSourceAgentSync(ctx, request)
		suite.Require().NoError(err, "Failed to trigger data source agent sync")
		suite.Require().NotNil(result, "Result should not be nil")
		suite.Equal(createdDataSource.Id, result.Id)
	})

	suite.Run("Delete Data Source with Parent", func() {
		if createdDataSource == nil {
			suite.T().Log("Skipping TestH_DeleteDataSource as no data sources were created")
			suite.T().SkipNow()
		}

		err := dataSourceClient.DeleteDataSource(ctx, createdDataSource.Id)
		suite.Require().NoError(err, "Failed to delete data source")

		// Verify deletion by attempting to get the data source
		_, err = dataSourceClient.GetDataSource(ctx, createdDataSource.Id)
		suite.Require().Error(err, "Expected error when getting deleted data source")
	})

	suite.Run("Delete Parent Data Source after deletion of a child", func() {
		if parentDataSource == nil {
			suite.T().Log("Skipping TestI_DeleteParentDataSource as no parent data source was created")
			suite.T().SkipNow()
		}

		err := dataSourceClient.DeleteDataSource(ctx, parentDataSource.Id)
		suite.Require().NoError(err, "Failed to delete parent data source")

		_, err = dataSourceClient.GetDataSource(ctx, parentDataSource.Id)
		suite.Require().Error(err, "Expected error when getting deleted data source")
	})
}

func (suite *DataSourceServiceTestSuite) TestGetUnexistingDataSource() {
	ctx := suite.T().Context()
	nonExistentId := "non-existent-id"

	_, err := suite.dataSourceClient.GetDataSource(ctx, nonExistentId)
	suite.Require().Error(err, "Expected error when getting non-existent data source")

	var notFoundErr *types.ErrNotFound
	suite.Require().ErrorAs(err, &notFoundErr)
	suite.Require().ErrorContains(notFoundErr, "Data source not found")
}

func (suite *DataSourceServiceTestSuite) TestDeleteNonExistentDataSource() {
	ctx := suite.T().Context()
	nonExistentId := "non-existent-id"

	err := suite.dataSourceClient.DeleteDataSource(ctx, nonExistentId)
	suite.Require().Error(err, "Expected error when deleting non-existent data source")

	var permErr *types.ErrPermissionDenied
	suite.Require().ErrorAs(err, &permErr)
	suite.Require().ErrorContains(permErr, "permission denied (data_source, delete) (non-existent-id)")
}

// fakeGraphQLClient returns a canned JSON "data" payload (or error) for every request.
type fakeGraphQLClient struct {
	data    string
	err     error
	request *graphql.Request
}

func (f *fakeGraphQLClient) MakeRequest(_ context.Context, req *graphql.Request, resp *graphql.Response) error {
	f.request = req

	if f.err != nil {
		return f.err
	}

	return json.Unmarshal([]byte(f.data), resp.Data)
}

const capabilitiesResponse = `{
  "dataSource": {
    "__typename": "DataSource",
    "supportsColumnMasking": true,
    "supportsRowFiltering": true,
    "supportsDataSharing": false,
    "dataObjectTypes": [
      {"name": "table", "type": "table", "label": "Table", "children": ["column"], "canBeMasked": false, "canBeFiltered": true},
      {"name": "column", "type": "column", "label": null, "children": [], "canBeMasked": true, "canBeFiltered": false}
    ],
    "maskingMetadata": {
      "defaultMaskExternalName": "NULL",
      "maskTypes": [
        {"externalId": "NULL", "displayName": "Null", "description": "Replace with null", "dataTypes": ["string"]}
      ],
      "applicableTypes": ["column"]
    },
    "filterMetadata": {"filterOverridePermissions": ["SELECT_ALL"], "applicableTypes": ["table"]},
    "shareMetadata": {"applicableTypes": ["schema"], "commonParentType": "database"}
  }
}`

func TestGetDataSourceCapabilities(t *testing.T) {
	t.Run("returns all capabilities", func(t *testing.T) {
		fake := &fakeGraphQLClient{data: capabilitiesResponse}
		client := services.NewDataSourceClient(fake)

		got, err := client.GetDataSourceCapabilities(t.Context(), "ds-1")
		require.NoError(t, err)
		require.NotNil(t, got)

		assert.Equal(t, "ds-1", fake.request.Variables.(interface{ GetId() string }).GetId())
		assert.True(t, got.SupportsColumnMasking)
		assert.True(t, got.SupportsRowFiltering)
		assert.False(t, got.SupportsDataSharing)

		require.Len(t, got.DataObjectTypes, 2)
		assert.Equal(t, "table", got.DataObjectTypes[0].Name)
		assert.Equal(t, []string{"column"}, got.DataObjectTypes[0].Children)
		assert.True(t, got.DataObjectTypes[0].CanBeFiltered)
		assert.False(t, got.DataObjectTypes[0].CanBeMasked)
		require.NotNil(t, got.DataObjectTypes[0].Label)
		assert.Equal(t, "Table", *got.DataObjectTypes[0].Label)
		assert.Nil(t, got.DataObjectTypes[1].Label)
		assert.True(t, got.DataObjectTypes[1].CanBeMasked)

		require.NotNil(t, got.MaskingMetadata)
		require.NotNil(t, got.MaskingMetadata.DefaultMaskExternalName)
		assert.Equal(t, "NULL", *got.MaskingMetadata.DefaultMaskExternalName)
		assert.Equal(t, []string{"column"}, got.MaskingMetadata.ApplicableTypes)
		require.Len(t, got.MaskingMetadata.MaskTypes, 1)
		assert.Equal(t, "NULL", got.MaskingMetadata.MaskTypes[0].ExternalId)

		require.NotNil(t, got.FilterMetadata)
		assert.Equal(t, []string{"SELECT_ALL"}, got.FilterMetadata.FilterOverridePermissions)
		assert.Equal(t, []string{"table"}, got.FilterMetadata.ApplicableTypes)

		require.NotNil(t, got.ShareMetadata)
		assert.Equal(t, []string{"schema"}, got.ShareMetadata.ApplicableTypes)
		require.NotNil(t, got.ShareMetadata.CommonParentType)
		assert.Equal(t, "database", *got.ShareMetadata.CommonParentType)
	})

	t.Run("data source without metadata", func(t *testing.T) {
		fake := &fakeGraphQLClient{data: `{"dataSource": {"__typename": "DataSource",
			"supportsColumnMasking": false, "supportsRowFiltering": false, "supportsDataSharing": false,
			"dataObjectTypes": [], "maskingMetadata": null, "filterMetadata": null, "shareMetadata": null}}`}

		got, err := services.NewDataSourceClient(fake).GetDataSourceCapabilities(t.Context(), "ds-1")
		require.NoError(t, err)
		assert.Empty(t, got.DataObjectTypes)
		assert.Nil(t, got.MaskingMetadata)
		assert.Nil(t, got.FilterMetadata)
		assert.Nil(t, got.ShareMetadata)
	})

	t.Run("permission denied", func(t *testing.T) {
		fake := &fakeGraphQLClient{data: `{"dataSource": {"__typename": "PermissionDeniedError", "message": "nope"}}`}

		got, err := services.NewDataSourceClient(fake).GetDataSourceCapabilities(t.Context(), "ds-1")
		assert.Nil(t, got)

		var permErr *types.ErrPermissionDenied
		require.ErrorAs(t, err, &permErr)
		assert.Equal(t, "nope", permErr.ServerMsg)
	})

	t.Run("not found", func(t *testing.T) {
		fake := &fakeGraphQLClient{data: `{"dataSource": {"__typename": "NotFoundError", "message": "missing"}}`}

		got, err := services.NewDataSourceClient(fake).GetDataSourceCapabilities(t.Context(), "ds-1")
		assert.Nil(t, got)

		var nfErr *types.ErrNotFound
		require.ErrorAs(t, err, &nfErr)
		assert.Equal(t, "ds-1", nfErr.Id)
		assert.Equal(t, "missing", nfErr.ServerMsg)
	})

	t.Run("unexpected response type", func(t *testing.T) {
		fake := &fakeGraphQLClient{data: `{"dataSource": {"__typename": "InvalidInputError", "message": "bad"}}`}

		got, err := services.NewDataSourceClient(fake).GetDataSourceCapabilities(t.Context(), "ds-1")
		assert.Nil(t, got)
		require.ErrorContains(t, err, "unexpected response type")
	})

	t.Run("transport error is wrapped as client error", func(t *testing.T) {
		boom := errors.New("boom")
		fake := &fakeGraphQLClient{err: boom}

		got, err := services.NewDataSourceClient(fake).GetDataSourceCapabilities(t.Context(), "ds-1")
		assert.Nil(t, got)
		require.ErrorContains(t, err, boom.Error())
		var clientErr *types.ErrClient
		require.ErrorAs(t, err, &clientErr)
	})
}
