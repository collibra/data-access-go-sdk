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
	require.ErrorIs(t, accessControl.FilterCriteria.Err(), scalar.ErrFilterCriteriaTooDeep)
	require.Nil(t, accessControl.FilterCriteria.Expression)
}

// TestFilterCriteriaEnumsMatchSchema makes sure the operator and reference type values of the filter criteria, which
// cannot use the generated enums because of the package dependencies, stay in sync with the GraphQL schema.
func TestFilterCriteriaEnumsMatchSchema(t *testing.T) {
	var comparison []string
	for _, v := range []scalar.FilterComparisonOperator{
		scalar.FilterComparisonOperatorEqual, scalar.FilterComparisonOperatorNotEqual,
		scalar.FilterComparisonOperatorLessThan, scalar.FilterComparisonOperatorLessThanOrEqual,
		scalar.FilterComparisonOperatorGreaterThan, scalar.FilterComparisonOperatorGreaterThanOrEqual,
	} {
		comparison = append(comparison, string(v))
	}

	require.ElementsMatch(t, enumValues(schema.AllDataComparisonExpressionComparisonOperator), comparison)
	require.ElementsMatch(t, enumValues(schema.AllBinaryExpressionAggregatorOperator),
		[]string{string(scalar.FilterAggregatorOperatorAnd), string(scalar.FilterAggregatorOperatorOr)})
	require.ElementsMatch(t, enumValues(schema.AllBinaryExpressionUnaryExpressionOperator),
		[]string{string(scalar.FilterUnaryOperatorNot)})
	require.ElementsMatch(t, enumValues(schema.AllDataComparisonExpressionEntityType),
		[]string{
			string(scalar.FilterReferenceTypeDataObject),
			string(scalar.FilterReferenceTypeColumnByName),
			string(scalar.FilterReferenceTypeColumnByTag),
		})
}

func enumValues[T ~string](values []T) []string {
	result := make([]string, 0, len(values))
	for _, v := range values {
		result = append(result, string(v))
	}

	return result
}
