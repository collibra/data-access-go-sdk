package schema_test

import (
	"encoding/json"
	"testing"

	"github.com/collibra/data-access-go-sdk/internal/scalar"
	"github.com/collibra/data-access-go-sdk/internal/schema"
	"github.com/stretchr/testify/require"
)

// TestAccessControlFilterCriteriaTooDeep checks that a too deep filter is reported on the access control after the
// response has been decoded by the generated client types, without failing the decoding of the access control itself.
func TestAccessControlFilterCriteriaTooDeep(t *testing.T) {
	data := `{"id":"ac-1","name":"filter","filterCriteria":{"__typename":"DataComparisonExpressionAggregator",
"aggregatorOperator":"Or","operands":[{"__typename":"DataComparisonExpressionAggregator"}]}}`

	var accessControl schema.AccessControl

	require.NoError(t, json.Unmarshal([]byte(data), &accessControl))
	require.Equal(t, "ac-1", accessControl.Id)
	require.ErrorIs(t, accessControl.FilterCriteria.Err, scalar.ErrFilterCriteriaTooDeep)
	require.Nil(t, accessControl.FilterCriteria.Expression)
}
