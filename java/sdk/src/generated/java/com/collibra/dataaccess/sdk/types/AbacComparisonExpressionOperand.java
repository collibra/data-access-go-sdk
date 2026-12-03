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
    @JsonSubTypes.Type(value = AbacComparisonExpressionBinaryLiteral.class, name = "AbacComparisonExpressionBinaryLiteral"),
    @JsonSubTypes.Type(value = AbacComparisonExpressionStringLiteral.class, name = "AbacComparisonExpressionStringLiteral"),
    @JsonSubTypes.Type(value = AbacComparisonExpressionStringListLiteral.class, name = "AbacComparisonExpressionStringListLiteral")
})
public interface AbacComparisonExpressionOperand {
}
