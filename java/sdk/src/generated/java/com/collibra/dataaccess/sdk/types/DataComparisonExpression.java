package com.collibra.dataaccess.sdk.types;

import com.collibra.dataaccess.sdk.Generated;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

@Generated
@JsonTypeInfo(
    use = JsonTypeInfo.Id.NAME,
    include = JsonTypeInfo.As.PROPERTY,
    property = "__typename"
)
@JsonSubTypes({
    @JsonSubTypes.Type(value = BinaryExpressionLiteralBool.class, name = "BinaryExpressionLiteralBool"),
    @JsonSubTypes.Type(value = DataComparisonExpressionComparison.class, name = "DataComparisonExpressionComparison"),
    @JsonSubTypes.Type(value = DataComparisonExpressionAggregator.class, name = "DataComparisonExpressionAggregator"),
    @JsonSubTypes.Type(value = DataComparisonExpressionUnaryExpression.class, name = "DataComparisonExpressionUnaryExpression")
})
public interface DataComparisonExpression {
}
