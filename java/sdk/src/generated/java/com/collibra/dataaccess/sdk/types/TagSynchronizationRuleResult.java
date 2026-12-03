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
    @JsonSubTypes.Type(value = AssetTypeTagSynchronizationRule.class, name = "AssetTypeTagSynchronizationRule"),
    @JsonSubTypes.Type(value = DataClassificationTagSynchronizationRule.class, name = "DataClassificationTagSynchronizationRule"),
    @JsonSubTypes.Type(value = PermissionDeniedError.class, name = "PermissionDeniedError"),
    @JsonSubTypes.Type(value = InvalidInputError.class, name = "InvalidInputError"),
    @JsonSubTypes.Type(value = NotFoundError.class, name = "NotFoundError")
})
public interface TagSynchronizationRuleResult {
}
