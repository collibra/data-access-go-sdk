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
    @JsonSubTypes.Type(value = AbacComparisonExpressionComparison.class, name = "AbacComparisonExpressionComparison"),
    @JsonSubTypes.Type(value = AbacComparisonExpressionAggregator.class, name = "AbacComparisonExpressionAggregator"),
    @JsonSubTypes.Type(value = AbacComparisonExpressionUnaryExpression.class, name = "AbacComparisonExpressionUnaryExpression")
})
public interface AbacComparisonExpression {
}
