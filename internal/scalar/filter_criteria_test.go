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
		require.NoError(t, json.Unmarshal([]byte(data), &f))
		require.ErrorIs(t, f.Err(), ErrFilterCriteriaTooDeep)
		require.Nil(t, f.Expression)
	})

	t.Run("unary operand deeper than selected", func(t *testing.T) {
		var f FilterCriteria

		data := `{"__typename":"DataComparisonExpressionUnaryExpression","unaryOperator":"Not","operand":{"__typename":"DataComparisonExpressionUnaryExpression"}}`
		require.NoError(t, json.Unmarshal([]byte(data), &f))
		require.ErrorIs(t, f.Err(), ErrFilterCriteriaTooDeep)
	})

	t.Run("not of an aggregator", func(t *testing.T) {
		var f FilterCriteria

		data := `{"__typename":"DataComparisonExpressionUnaryExpression","unaryOperator":"Not","operand":` + aggregatorJSON("Or", comparisonJSON, comparisonJSON) + `}`
		require.NoError(t, json.Unmarshal([]byte(data), &f))
		require.NoError(t, f.Err())
		require.IsType(t, FilterUnary{}, f.Expression)
		require.IsType(t, FilterAggregator{}, f.Expression.(FilterUnary).Operand)
	})

	t.Run("5 levels decode and 6 levels are too deep", func(t *testing.T) {
		nest := func(levels int, innermost string) string {
			data := innermost
			for range levels {
				data = aggregatorJSON("And", data)
			}

			return data
		}

		var ok FilterCriteria

		require.NoError(t, json.Unmarshal([]byte(nest(5, comparisonJSON)), &ok))
		require.NoError(t, ok.Err())
		require.NotNil(t, ok.Expression)

		var tooDeep FilterCriteria

		// the 6th level is only selected by __typename
		require.NoError(t, json.Unmarshal([]byte(nest(5, `{"__typename":"DataComparisonExpressionAggregator"}`)), &tooDeep))
		require.ErrorIs(t, tooDeep.Err(), ErrFilterCriteriaTooDeep)
		require.Nil(t, tooDeep.Expression)
	})

	t.Run("literal and reference operands", func(t *testing.T) {
		comparison := func(right string) string {
			return `{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"Equal",` +
				`"leftOperand":{"__typename":"DataComparisonExpressionReference","entityType":"ColumnReferenceByTag","entityId":null,"tagKey":"pii","tagValue":"email"},` +
				`"rightOperand":` + right + `}`
		}

		tests := map[string]struct {
			right string
			want  FilterOperand
		}{
			"bool":   {`{"__typename":"DataComparisonExpressionBinaryLiteral","boolValue":true}`, FilterOperandBool{Value: true}},
			"float":  {`{"__typename":"DataComparisonExpressionFloatLiteral","floatValue":1.5}`, FilterOperandFloat{Value: 1.5}},
			"string": {`{"__typename":"DataComparisonExpressionStringLiteral","stringValue":"x"}`, FilterOperandString{Value: "x"}},
		}

		for name, tt := range tests {
			t.Run(name, func(t *testing.T) {
				var f FilterCriteria

				require.NoError(t, json.Unmarshal([]byte(comparison(tt.right)), &f))
				require.Equal(t, FilterComparison{
					Operator:     "Equal",
					LeftOperand:  FilterReference{EntityType: "ColumnReferenceByTag", TagKey: new("pii"), TagValue: new("email")},
					RightOperand: tt.want,
				}, f.Expression)
			})
		}
	})

	t.Run("malformed", func(t *testing.T) {
		tests := map[string]string{
			"missing operand":          `{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"Equal","leftOperand":null,"rightOperand":null}`,
			"unknown operand type":     `{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"Equal","leftOperand":{"__typename":"Other"},"rightOperand":{"__typename":"Other"}}`,
			"comparison no operator":   `{"__typename":"DataComparisonExpressionComparison","leftOperand":null,"rightOperand":null}`,
			"null aggregator operand":  aggregatorJSON("Or", comparisonJSON, `null`),
			"null literal":             `{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"Equal","leftOperand":{"__typename":"DataComparisonExpressionIntLiteral","intValue":null},"rightOperand":{"__typename":"DataComparisonExpressionIntLiteral","intValue":1}}`,
			"null aggregator operands": `{"__typename":"DataComparisonExpressionAggregator","aggregatorOperator":"Or","operands":null}`,
			"aggregator no operator":   `{"__typename":"DataComparisonExpressionAggregator","operands":[]}`,
			"unary no operator":        `{"__typename":"DataComparisonExpressionUnaryExpression","operand":{"__typename":"BinaryExpressionLiteralBool","value":true}}`,
			"null unary operand":       `{"__typename":"DataComparisonExpressionUnaryExpression","unaryOperator":"Not","operand":null}`,
			"literal without value":    `{"__typename":"BinaryExpressionLiteralBool"}`,
		}

		for name, data := range tests {
			t.Run(name, func(t *testing.T) {
				var f FilterCriteria

				err := json.Unmarshal([]byte(data), &f)
				require.Error(t, err)
				require.NotErrorIs(t, err, ErrFilterCriteriaTooDeep)
			})
		}
	})

	t.Run("unknown type", func(t *testing.T) {
		var f FilterCriteria

		require.Error(t, json.Unmarshal([]byte(`{"__typename":"Other"}`), &f))
	})
}

func TestFilterCriteriaMarshalRoundTrip(t *testing.T) {
	timestamp := `{"__typename":"DataComparisonExpressionTimestampLiteral","timestampValue":"2026-01-02T03:04:05Z"}`
	data := `{"__typename":"DataComparisonExpressionUnaryExpression","unaryOperator":"Not","operand":` +
		aggregatorJSON("Or",
			comparisonJSON,
			`{"__typename":"BinaryExpressionLiteralBool","value":false}`,
			`{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"GreaterThan",`+
				`"leftOperand":{"__typename":"DataComparisonExpressionReference","entityType":"ColumnReferenceByTag","entityId":null,"tagKey":"pii","tagValue":null},`+
				`"rightOperand":`+timestamp+`}`,
			`{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"NotEqual",`+
				`"leftOperand":{"__typename":"DataComparisonExpressionIntLiteral","intValue":2},`+
				`"rightOperand":{"__typename":"DataComparisonExpressionFloatLiteral","floatValue":2.5}}`,
			`{"__typename":"DataComparisonExpressionComparison","comparisonOperator":"Equal",`+
				`"leftOperand":{"__typename":"DataComparisonExpressionBinaryLiteral","boolValue":true},`+
				`"rightOperand":{"__typename":"DataComparisonExpressionStringLiteral","stringValue":"x"}}`,
		) + `}`

	for name, input := range map[string]string{"expression": data, "null": `null`, "too deep": `{"__typename":"DataComparisonExpressionAggregator"}`} {
		t.Run(name, func(t *testing.T) {
			var decoded FilterCriteria

			require.NoError(t, json.Unmarshal([]byte(input), &decoded))

			marshalled, err := json.Marshal(decoded)
			require.NoError(t, err)

			var roundTripped FilterCriteria

			require.NoError(t, json.Unmarshal(marshalled, &roundTripped))
			require.Equal(t, decoded, roundTripped)
		})
	}
}
