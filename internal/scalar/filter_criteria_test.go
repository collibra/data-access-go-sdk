package scalar

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const comparisonJSON = `{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"Equal",
"leftOperand":{"__typename":"DataComparisonExpressionReference","entityType":"ColumnReferenceByName","entityId":"country","tagKey":null,"tagValue":null},
"rightOperand":{"__typename":"DataComparisonExpressionStringLiteral","stringValue":"BE"}}`

func aggregatorJSON(operator string, operands ...string) string {
	result := `{"__typename":"DataComparisonExpressionAggregator","aggregatorOperator":"` + operator + `","operands":[`

	for i, operand := range operands {
		if i > 0 {
			result += ","
		}

		result += operand
	}

	return result + `]}`
}

func TestFilterCriteriaUnmarshal(t *testing.T) {
	t.Run("null", func(t *testing.T) {
		var f FilterCriteria

		require.NoError(t, json.Unmarshal([]byte(`null`), &f))
		require.Nil(t, f.Expression)
	})

	t.Run("or of ands", func(t *testing.T) {
		var f FilterCriteria

		data := aggregatorJSON("Or", aggregatorJSON("And", comparisonJSON, `{"__typename":"BinaryExpressionLiteralBool","value":true}`))
		require.NoError(t, json.Unmarshal([]byte(data), &f))

		eq := FilterComparison{
			Operator:     "Equal",
			LeftOperand:  FilterReference{EntityType: "ColumnReferenceByName", EntityID: new("country")},
			RightOperand: FilterOperandString{Value: "BE"},
		}
		require.Equal(t, FilterAggregator{Operator: "Or", Operands: []FilterExpression{
			FilterAggregator{Operator: "And", Operands: []FilterExpression{eq, FilterLiteralBool{Value: true}}},
		}}, f.Expression)
	})

	t.Run("unary and literals", func(t *testing.T) {
		var f FilterCriteria

		data := `{"__typename":"DataComparisonExpressionUnaryExpression","unaryOperator":"Not","operand":
{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"LessThan",
"leftOperand":{"__typename":"DataComparisonExpressionIntLiteral","intValue":1},
"rightOperand":{"__typename":"DataComparisonExpressionTimestampLiteral","timestampValue":"2026-01-02T03:04:05Z"}}}`
		require.NoError(t, json.Unmarshal([]byte(data), &f))
		require.Equal(t, FilterUnary{Operator: "Not", Operand: FilterComparison{
			Operator:     "LessThan",
			LeftOperand:  FilterOperandInt{Value: 1},
			RightOperand: FilterOperandTimestamp{Value: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)},
		}}, f.Expression)
	})

	t.Run("aggregator deeper than selected", func(t *testing.T) {
		var f FilterCriteria

		// the query only selects the __typename of an aggregator below the deepest level
		data := aggregatorJSON("Or", comparisonJSON, `{"__typename":"DataComparisonExpressionAggregator"}`)
		require.ErrorIs(t, json.Unmarshal([]byte(data), &f), ErrFilterCriteriaTooDeep)
	})

	t.Run("unary operand deeper than selected", func(t *testing.T) {
		var f FilterCriteria

		data := `{"__typename":"DataComparisonExpressionUnaryExpression","unaryOperator":"Not","operand":{"__typename":"DataComparisonExpressionAggregator"}}`
		require.ErrorIs(t, json.Unmarshal([]byte(data), &f), ErrFilterCriteriaTooDeep)
	})

	t.Run("unknown type", func(t *testing.T) {
		var f FilterCriteria

		require.Error(t, json.Unmarshal([]byte(`{"__typename":"Other"}`), &f))
	})
}
