package scalar

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// ErrFilterCriteriaTooDeep is reported (in FilterCriteria.Err) when the filter criteria of an access control is nested
// deeper than the selection set of the SDK retrieves: 5 levels of aggregators and unary expressions, where the operand
// of a unary expression at the deepest level can only be a literal or comparison. The GraphQL schema allows
// arbitrarily deep expressions, but a query can only select a fixed depth, so deeper expressions would otherwise be
// silently truncated.
var ErrFilterCriteriaTooDeep = errors.New("filter criteria is nested deeper than the SDK can retrieve")

const (
	typeLiteralBool = "BinaryExpressionLiteralBool"
	typeComparison  = "DataComparisonExpressionComparison"
	typeAggregator  = "DataComparisonExpressionAggregator"
	typeUnary       = "DataComparisonExpressionUnaryExpression"

	typeReference        = "DataComparisonExpressionReference"
	typeOperandBool      = "DataComparisonExpressionBinaryLiteral"
	typeOperandInt       = "DataComparisonExpressionIntLiteral"
	typeOperandFloat     = "DataComparisonExpressionFloatLiteral"
	typeOperandString    = "DataComparisonExpressionStringLiteral"
	typeOperandTimestamp = "DataComparisonExpressionTimestampLiteral"
)

// FilterCriteria holds the row filter criteria of an access control with action Filter.
// It is bound to the filterCriteria field of AccessControl, which is a recursive union in the GraphQL schema.
//
// A filter that is nested deeper than the SDK retrieves does not fail the call that returns the access control.
// Instead Expression is nil and Err is ErrFilterCriteriaTooDeep, so the other access controls stay readable.
//
// FilterCriteria can only be decoded from a GraphQL response. It has no MarshalJSON, so re-marshalling an
// AccessControl does not produce JSON that decodes back to the same filter criteria.
type FilterCriteria struct {
	// Expression is nil if the access control has no filter criteria or if Err is set.
	Expression FilterExpression
	// Err is ErrFilterCriteriaTooDeep if the filter criteria could not be retrieved completely. Check with errors.Is.
	Err error
}

// FilterExpression is one of FilterLiteralBool, FilterComparison, FilterAggregator or FilterUnary.
type FilterExpression interface {
	filterExpression()
}

// FilterLiteralBool is a boolean literal (`true` or `false`).
type FilterLiteralBool struct {
	Value bool
}

// FilterComparison is a single comparison (e.g. `A < B`).
// Operator is the value of the DataComparisonExpressionComparisonOperator enum (e.g. "Equal", "LessThan").
type FilterComparison struct {
	Operator     string
	LeftOperand  FilterOperand
	RightOperand FilterOperand
}

// FilterAggregator combines its operands with a single operator (e.g. `X OR Y OR Z`).
// Operator is the value of the BinaryExpressionAggregatorOperator enum ("And" or "Or").
type FilterAggregator struct {
	Operator string
	Operands []FilterExpression
}

// FilterUnary applies a unary operator (e.g. `NOT X`).
// Operator is the value of the BinaryExpressionUnaryExpressionOperator enum ("Not").
type FilterUnary struct {
	Operator string
	Operand  FilterExpression
}

func (FilterLiteralBool) filterExpression() {}
func (FilterComparison) filterExpression()  {}
func (FilterAggregator) filterExpression()  {}
func (FilterUnary) filterExpression()       {}

// FilterOperand is one of the operands of a FilterComparison: FilterReference or one of the literal operands.
type FilterOperand interface {
	filterOperand()
}

// FilterReference refers to an object in the Collibra Data Access graph.
// EntityType is the value of the DataComparisonExpressionEntityType enum.
// EntityID is not set for a reference by tag, TagKey and TagValue are only set for a reference by tag.
type FilterReference struct {
	EntityType string
	EntityID   *string
	TagKey     *string
	TagValue   *string
}

type FilterOperandBool struct{ Value bool }
type FilterOperandInt struct{ Value int }
type FilterOperandFloat struct{ Value float64 }
type FilterOperandString struct{ Value string }
type FilterOperandTimestamp struct{ Value time.Time }

func (FilterReference) filterOperand()        {}
func (FilterOperandBool) filterOperand()      {}
func (FilterOperandInt) filterOperand()       {}
func (FilterOperandFloat) filterOperand()     {}
func (FilterOperandString) filterOperand()    {}
func (FilterOperandTimestamp) filterOperand() {}

type rawFilterExpression struct {
	Typename string `json:"__typename"`
	Value    *bool  `json:"value"`

	// the operators are aliased in the query, because their types conflict
	ComparisonOperator *string `json:"comparisonOperator"`
	AggregatorOperator *string `json:"aggregatorOperator"`
	UnaryOperator      *string `json:"unaryOperator"`

	LeftOperand  json.RawMessage   `json:"leftOperand"`
	RightOperand json.RawMessage   `json:"rightOperand"`
	Operands     []json.RawMessage `json:"operands"`
	Operand      json.RawMessage   `json:"operand"`
}

type rawFilterOperand struct {
	Typename   string  `json:"__typename"`
	EntityType string  `json:"entityType"`
	EntityID   *string `json:"entityId"`
	TagKey     *string `json:"tagKey"`
	TagValue   *string `json:"tagValue"`

	// the literal values are aliased in the query, because their types conflict
	BoolValue      json.RawMessage `json:"boolValue"`
	IntValue       json.RawMessage `json:"intValue"`
	FloatValue     json.RawMessage `json:"floatValue"`
	StringValue    json.RawMessage `json:"stringValue"`
	TimestampValue json.RawMessage `json:"timestampValue"`
}

// UnmarshalJSON decodes the filterCriteria field.
// An expression that is nested deeper than what the query selects shows up as an aggregator or unary expression
// without its fields. That is reported in Err as ErrFilterCriteriaTooDeep instead of returning a partial expression.
// Any other malformed content fails the decoding.
func (f *FilterCriteria) UnmarshalJSON(data []byte) error {
	expression, err := unmarshalFilterExpression(data)
	if errors.Is(err, ErrFilterCriteriaTooDeep) {
		f.Expression = nil
		f.Err = ErrFilterCriteriaTooDeep

		return nil
	}

	if err != nil {
		return err
	}

	f.Expression = expression
	f.Err = nil

	return nil
}

func unmarshalFilterExpression(data json.RawMessage) (FilterExpression, error) {
	if isJSONNull(data) {
		return nil, nil
	}

	var raw rawFilterExpression
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("unmarshal filter expression: %w", err)
	}

	switch raw.Typename {
	case typeLiteralBool:
		if raw.Value == nil {
			return nil, errors.New("filter expression literal has no value")
		}

		return FilterLiteralBool{Value: *raw.Value}, nil
	case typeComparison:
		return unmarshalFilterComparison(&raw)
	case typeAggregator:
		// the query selects the operands of an aggregator up to a fixed depth
		if raw.AggregatorOperator == nil || raw.Operands == nil {
			return nil, ErrFilterCriteriaTooDeep
		}

		operands := make([]FilterExpression, 0, len(raw.Operands))

		for _, rawOperand := range raw.Operands {
			if isJSONNull(rawOperand) {
				return nil, errors.New("filter aggregator has a missing operand")
			}

			operand, err := unmarshalFilterExpression(rawOperand)
			if err != nil {
				return nil, err
			}

			operands = append(operands, operand)
		}

		return FilterAggregator{Operator: *raw.AggregatorOperator, Operands: operands}, nil
	case typeUnary:
		if raw.UnaryOperator == nil {
			return nil, ErrFilterCriteriaTooDeep
		}

		if isJSONNull(raw.Operand) {
			return nil, errors.New("filter unary expression has a missing operand")
		}

		// an operand that is nested deeper than the query selects is reported as too deep
		operand, err := unmarshalFilterExpression(raw.Operand)
		if err != nil {
			return nil, err
		}

		return FilterUnary{Operator: *raw.UnaryOperator, Operand: operand}, nil
	default:
		return nil, fmt.Errorf("unknown filter expression type %q", raw.Typename)
	}
}

func unmarshalFilterComparison(raw *rawFilterExpression) (FilterExpression, error) {
	if raw.ComparisonOperator == nil {
		return nil, errors.New("filter comparison has no operator")
	}

	left, err := unmarshalFilterOperand(raw.LeftOperand)
	if err != nil {
		return nil, err
	}

	right, err := unmarshalFilterOperand(raw.RightOperand)
	if err != nil {
		return nil, err
	}

	return FilterComparison{Operator: *raw.ComparisonOperator, LeftOperand: left, RightOperand: right}, nil
}

func unmarshalFilterOperand(data json.RawMessage) (FilterOperand, error) {
	if isJSONNull(data) {
		return nil, errors.New("filter comparison has a missing operand")
	}

	var raw rawFilterOperand
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("unmarshal filter operand: %w", err)
	}

	switch raw.Typename {
	case typeReference:
		return FilterReference{EntityType: raw.EntityType, EntityID: raw.EntityID, TagKey: raw.TagKey, TagValue: raw.TagValue}, nil
	case typeOperandBool:
		return unmarshalLiteral(raw.BoolValue, func(v bool) FilterOperand { return FilterOperandBool{Value: v} })
	case typeOperandInt:
		return unmarshalLiteral(raw.IntValue, func(v int) FilterOperand { return FilterOperandInt{Value: v} })
	case typeOperandFloat:
		return unmarshalLiteral(raw.FloatValue, func(v float64) FilterOperand { return FilterOperandFloat{Value: v} })
	case typeOperandString:
		return unmarshalLiteral(raw.StringValue, func(v string) FilterOperand { return FilterOperandString{Value: v} })
	case typeOperandTimestamp:
		return unmarshalLiteral(raw.TimestampValue, func(v time.Time) FilterOperand { return FilterOperandTimestamp{Value: v} })
	default:
		return nil, fmt.Errorf("unknown filter operand type %q", raw.Typename)
	}
}

func unmarshalLiteral[T any](data json.RawMessage, build func(T) FilterOperand) (FilterOperand, error) {
	if isJSONNull(data) {
		return nil, errors.New("filter operand has no value")
	}

	var value T
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, fmt.Errorf("unmarshal filter operand value: %w", err)
	}

	return build(value), nil
}

func isJSONNull(data json.RawMessage) bool {
	return len(data) == 0 || string(data) == "null"
}
