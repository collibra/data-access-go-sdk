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

const keyTypename = "__typename"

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
// Instead Expression is nil and Err() is ErrFilterCriteriaTooDeep, so the other access controls stay readable.
// Check Err() before using Expression, because a nil Expression is also what an access control without filter
// criteria has.
//
// FilterCriteria marshals to the same JSON it is decoded from, so a re-marshalled AccessControl decodes back to the
// same filter criteria.
type FilterCriteria struct {
	// Expression is nil if the access control has no filter criteria or if Err() is not nil.
	Expression FilterExpression

	err error
}

// Err returns ErrFilterCriteriaTooDeep if the filter criteria could not be retrieved completely, check it with
// errors.Is. It returns nil otherwise.
func (f FilterCriteria) Err() error {
	return f.err
}

// FilterExpression is one of FilterLiteralBool, FilterComparison, FilterAggregator or FilterUnary.
type FilterExpression interface {
	filterExpression()
}

// FilterLiteralBool is a boolean literal (`true` or `false`).
type FilterLiteralBool struct {
	Value bool
}

// FilterComparisonOperator is the operator of a FilterComparison.
type FilterComparisonOperator string

const (
	FilterComparisonOperatorEqual              FilterComparisonOperator = "Equal"
	FilterComparisonOperatorNotEqual           FilterComparisonOperator = "NotEqual"
	FilterComparisonOperatorLessThan           FilterComparisonOperator = "LessThan"
	FilterComparisonOperatorLessThanOrEqual    FilterComparisonOperator = "LessThanOrEqual"
	FilterComparisonOperatorGreaterThan        FilterComparisonOperator = "GreaterThan"
	FilterComparisonOperatorGreaterThanOrEqual FilterComparisonOperator = "GreaterThanOrEqual"
)

// FilterAggregatorOperator is the operator of a FilterAggregator.
type FilterAggregatorOperator string

const (
	FilterAggregatorOperatorAnd FilterAggregatorOperator = "And"
	FilterAggregatorOperatorOr  FilterAggregatorOperator = "Or"
)

// FilterUnaryOperator is the operator of a FilterUnary.
type FilterUnaryOperator string

const (
	FilterUnaryOperatorNot FilterUnaryOperator = "Not"
)

// FilterReferenceType is the way a FilterReference refers to an object.
type FilterReferenceType string

const (
	// FilterReferenceTypeDataObject references through the data object ID.
	FilterReferenceTypeDataObject FilterReferenceType = "DataObject"
	// FilterReferenceTypeColumnByName references through the column name.
	FilterReferenceTypeColumnByName FilterReferenceType = "ColumnReferenceByName"
	// FilterReferenceTypeColumnByTag references through a tag: the column of each table that carries the tag key (and
	// value, when set).
	FilterReferenceTypeColumnByTag FilterReferenceType = "ColumnReferenceByTag"
)

// FilterComparison is a single comparison (e.g. `A < B`).
type FilterComparison struct {
	Operator     FilterComparisonOperator
	LeftOperand  FilterOperand
	RightOperand FilterOperand
}

// FilterAggregator combines its operands with a single operator (e.g. `X OR Y OR Z`).
type FilterAggregator struct {
	Operator FilterAggregatorOperator
	Operands []FilterExpression
}

// FilterUnary applies a unary operator (e.g. `NOT X`).
type FilterUnary struct {
	Operator FilterUnaryOperator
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
// EntityID is not set for a reference by tag, TagKey and TagValue are only set for a reference by tag.
type FilterReference struct {
	EntityType FilterReferenceType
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

	LeftOperand  json.RawMessage `json:"leftOperand"`
	RightOperand json.RawMessage `json:"rightOperand"`
	Operands     json.RawMessage `json:"operands"`
	Operand      json.RawMessage `json:"operand"`
}

type rawFilterOperand struct {
	Typename   string              `json:"__typename"`
	EntityType FilterReferenceType `json:"entityType"`
	EntityID   *string             `json:"entityId"`
	TagKey     *string             `json:"tagKey"`
	TagValue   *string             `json:"tagValue"`

	// the literal values are aliased in the query, because their types conflict
	BoolValue      json.RawMessage `json:"boolValue"`
	IntValue       json.RawMessage `json:"intValue"`
	FloatValue     json.RawMessage `json:"floatValue"`
	StringValue    json.RawMessage `json:"stringValue"`
	TimestampValue json.RawMessage `json:"timestampValue"`
}

// UnmarshalJSON decodes the filterCriteria field.
// An expression that is nested deeper than what the query selects shows up as an aggregator or unary expression
// without its fields. That is reported by Err() as ErrFilterCriteriaTooDeep instead of returning a partial expression.
// Any other malformed content fails the decoding.
func (f *FilterCriteria) UnmarshalJSON(data []byte) error {
	expression, err := unmarshalFilterExpression(data)
	if errors.Is(err, ErrFilterCriteriaTooDeep) {
		f.Expression = nil
		f.err = ErrFilterCriteriaTooDeep

		return nil
	}

	if err != nil {
		return err
	}

	f.Expression = expression
	f.err = nil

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
		return unmarshalFilterAggregator(&raw)
	case typeUnary:
		return unmarshalFilterUnary(&raw)
	default:
		return nil, fmt.Errorf("unknown filter expression type %q", raw.Typename)
	}
}

// The query selects the fields of an aggregator or unary expression up to a fixed depth. Below that, only the
// __typename is selected, so none of the fields is present. That is different from a node where some fields are
// missing or null, which is malformed.
func unmarshalFilterAggregator(raw *rawFilterExpression) (FilterExpression, error) {
	if raw.AggregatorOperator == nil && len(raw.Operands) == 0 {
		return nil, ErrFilterCriteriaTooDeep
	}

	if raw.AggregatorOperator == nil {
		return nil, errors.New("filter aggregator has no operator")
	}

	if isJSONNull(raw.Operands) {
		return nil, errors.New("filter aggregator has no operands")
	}

	var rawOperands []json.RawMessage
	if err := json.Unmarshal(raw.Operands, &rawOperands); err != nil {
		return nil, fmt.Errorf("unmarshal filter aggregator operands: %w", err)
	}

	operands := make([]FilterExpression, 0, len(rawOperands))

	for _, rawOperand := range rawOperands {
		if isJSONNull(rawOperand) {
			return nil, errors.New("filter aggregator has a missing operand")
		}

		operand, err := unmarshalFilterExpression(rawOperand)
		if err != nil {
			return nil, err
		}

		operands = append(operands, operand)
	}

	return FilterAggregator{Operator: FilterAggregatorOperator(*raw.AggregatorOperator), Operands: operands}, nil
}

func unmarshalFilterUnary(raw *rawFilterExpression) (FilterExpression, error) {
	if raw.UnaryOperator == nil && len(raw.Operand) == 0 {
		return nil, ErrFilterCriteriaTooDeep
	}

	if raw.UnaryOperator == nil {
		return nil, errors.New("filter unary expression has no operator")
	}

	if isJSONNull(raw.Operand) {
		return nil, errors.New("filter unary expression has a missing operand")
	}

	// an operand that is nested deeper than the query selects is reported as too deep
	operand, err := unmarshalFilterExpression(raw.Operand)
	if err != nil {
		return nil, err
	}

	return FilterUnary{Operator: FilterUnaryOperator(*raw.UnaryOperator), Operand: operand}, nil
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

	return FilterComparison{Operator: FilterComparisonOperator(*raw.ComparisonOperator), LeftOperand: left, RightOperand: right}, nil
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

// MarshalJSON encodes the filter criteria in the same format as it is decoded from. Filter criteria that is too deep
// is encoded as an aggregator without fields, which decodes to the same ErrFilterCriteriaTooDeep.
func (f FilterCriteria) MarshalJSON() ([]byte, error) {
	if f.err != nil {
		return marshalJSON(map[string]any{keyTypename: typeAggregator})
	}

	if f.Expression == nil {
		return []byte("null"), nil
	}

	node, err := marshalFilterExpression(f.Expression)
	if err != nil {
		return nil, err
	}

	return marshalJSON(node)
}

func marshalJSON(v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshal filter criteria: %w", err)
	}

	return data, nil
}

func marshalFilterExpression(expression FilterExpression) (map[string]any, error) {
	switch e := expression.(type) {
	case FilterLiteralBool:
		return map[string]any{keyTypename: typeLiteralBool, "value": e.Value}, nil
	case FilterComparison:
		return map[string]any{
			keyTypename:          typeComparison,
			"comparisonOperator": e.Operator,
			"leftOperand":        marshalFilterOperand(e.LeftOperand),
			"rightOperand":       marshalFilterOperand(e.RightOperand),
		}, nil
	case FilterAggregator:
		operands := make([]map[string]any, 0, len(e.Operands))

		for _, operand := range e.Operands {
			node, err := marshalFilterExpression(operand)
			if err != nil {
				return nil, err
			}

			operands = append(operands, node)
		}

		return map[string]any{keyTypename: typeAggregator, "aggregatorOperator": e.Operator, "operands": operands}, nil
	case FilterUnary:
		operand, err := marshalFilterExpression(e.Operand)
		if err != nil {
			return nil, err
		}

		return map[string]any{keyTypename: typeUnary, "unaryOperator": e.Operator, "operand": operand}, nil
	default:
		return nil, fmt.Errorf("unknown filter expression %T", expression)
	}
}

func marshalFilterOperand(operand FilterOperand) map[string]any {
	switch o := operand.(type) {
	case FilterReference:
		return map[string]any{
			keyTypename:  typeReference,
			"entityType": o.EntityType,
			"entityId":   o.EntityID,
			"tagKey":     o.TagKey,
			"tagValue":   o.TagValue,
		}
	case FilterOperandBool:
		return map[string]any{keyTypename: typeOperandBool, "boolValue": o.Value}
	case FilterOperandInt:
		return map[string]any{keyTypename: typeOperandInt, "intValue": o.Value}
	case FilterOperandFloat:
		return map[string]any{keyTypename: typeOperandFloat, "floatValue": o.Value}
	case FilterOperandString:
		return map[string]any{keyTypename: typeOperandString, "stringValue": o.Value}
	case FilterOperandTimestamp:
		return map[string]any{keyTypename: typeOperandTimestamp, "timestampValue": o.Value}
	default:
		return nil
	}
}
