package types

import "github.com/collibra/data-access-go-sdk/internal/scalar"

// ErrFilterCriteriaTooDeep is returned by FilterCriteria.Err() when the filter criteria of an access control is nested deeper
// than the SDK retrieves (5 levels of aggregators and unary expressions). Check it with errors.Is.
var ErrFilterCriteriaTooDeep = scalar.ErrFilterCriteriaTooDeep

// FilterCriteria is the row filter criteria of an access control with action Filter.
// Expression is nil if the access control has no filter criteria, or if Err() is not nil.
type FilterCriteria = scalar.FilterCriteria

type (
	// FilterExpression is one of FilterLiteralBool, FilterComparison, FilterAggregator or FilterUnary.
	FilterExpression  = scalar.FilterExpression
	FilterLiteralBool = scalar.FilterLiteralBool
	FilterComparison  = scalar.FilterComparison
	FilterAggregator  = scalar.FilterAggregator
	FilterUnary       = scalar.FilterUnary

	FilterComparisonOperator = scalar.FilterComparisonOperator
	FilterAggregatorOperator = scalar.FilterAggregatorOperator
	FilterUnaryOperator      = scalar.FilterUnaryOperator
	FilterReferenceType      = scalar.FilterReferenceType

	// FilterOperand is one of FilterReference, FilterOperandBool, FilterOperandInt, FilterOperandFloat,
	// FilterOperandString or FilterOperandTimestamp.
	FilterOperand          = scalar.FilterOperand
	FilterReference        = scalar.FilterReference
	FilterOperandBool      = scalar.FilterOperandBool
	FilterOperandInt       = scalar.FilterOperandInt
	FilterOperandFloat     = scalar.FilterOperandFloat
	FilterOperandString    = scalar.FilterOperandString
	FilterOperandTimestamp = scalar.FilterOperandTimestamp
)

const (
	FilterComparisonOperatorEqual              = scalar.FilterComparisonOperatorEqual
	FilterComparisonOperatorNotEqual           = scalar.FilterComparisonOperatorNotEqual
	FilterComparisonOperatorLessThan           = scalar.FilterComparisonOperatorLessThan
	FilterComparisonOperatorLessThanOrEqual    = scalar.FilterComparisonOperatorLessThanOrEqual
	FilterComparisonOperatorGreaterThan        = scalar.FilterComparisonOperatorGreaterThan
	FilterComparisonOperatorGreaterThanOrEqual = scalar.FilterComparisonOperatorGreaterThanOrEqual

	FilterAggregatorOperatorAnd = scalar.FilterAggregatorOperatorAnd
	FilterAggregatorOperatorOr  = scalar.FilterAggregatorOperatorOr

	FilterUnaryOperatorNot = scalar.FilterUnaryOperatorNot

	FilterReferenceTypeDataObject   = scalar.FilterReferenceTypeDataObject
	FilterReferenceTypeColumnByName = scalar.FilterReferenceTypeColumnByName
	FilterReferenceTypeColumnByTag  = scalar.FilterReferenceTypeColumnByTag
)
