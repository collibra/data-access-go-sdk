package schema_test

import (
	"encoding/json"
	"testing"

	"github.com/collibra/data-access-go-sdk/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccessWhoItemShareItems(t *testing.T) {
	t.Run("data source", func(t *testing.T) {
		var item schema.AccessWhoItem

		require.NoError(t, json.Unmarshal([]byte(`{"type":"Grant","item":{"__typename":"DataSource","id":"ds1","name":"Snowflake","dataSourceType":"snowflake"}}`), &item))

		ds, ok := item.Item.(*schema.AccessWhoItemItemDataSource)
		require.True(t, ok, "got %T", item.Item)
		assert.Equal(t, "ds1", ds.Id)
		assert.Equal(t, "Snowflake", ds.Name)
		assert.Equal(t, "snowflake", ds.DataSourceType)
	})

	t.Run("share recipient", func(t *testing.T) {
		var item schema.AccessWhoItem

		require.NoError(t, json.Unmarshal([]byte(`{"type":"Grant","item":{"__typename":"DataShareRecipient","id":"acct-1"}}`), &item))

		recipient, ok := item.Item.(*schema.AccessWhoItemItemDataShareRecipient)
		require.True(t, ok, "got %T", item.Item)
		assert.Equal(t, "acct-1", recipient.Id)
	})
}

func TestAccessWhoItemAccessControlAction(t *testing.T) {
	var item schema.AccessWhoItem

	require.NoError(t, json.Unmarshal([]byte(`{"type":"WhoGrant","item":{"__typename":"AccessControl","id":"ac-1","name":"EMEA Sales","action":"Group"}}`), &item))

	accessControl, ok := item.Item.(*schema.AccessWhoItemItemAccessControl)
	require.True(t, ok, "got %T", item.Item)
	assert.Equal(t, "ac-1", accessControl.Id)
	assert.Equal(t, "EMEA Sales", accessControl.Name)
	assert.Equal(t, schema.AccessControlActionGroup, accessControl.Action)
}
