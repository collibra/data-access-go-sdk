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
    @JsonSubTypes.Type(value = DataComparisonExpressionReference.class, name = "DataComparisonExpressionReference"),
    @JsonSubTypes.Type(value = DataComparisonExpressionBinaryLiteral.class, name = "DataComparisonExpressionBinaryLiteral"),
    @JsonSubTypes.Type(value = DataComparisonExpressionIntLiteral.class, name = "DataComparisonExpressionIntLiteral"),
    @JsonSubTypes.Type(value = DataComparisonExpressionFloatLiteral.class, name = "DataComparisonExpressionFloatLiteral"),
    @JsonSubTypes.Type(value = DataComparisonExpressionStringLiteral.class, name = "DataComparisonExpressionStringLiteral"),
    @JsonSubTypes.Type(value = DataComparisonExpressionTimestampLiteral.class, name = "DataComparisonExpressionTimestampLiteral")
})
public interface DataComparisonExpressionOperand {
}
