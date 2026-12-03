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
    @JsonSubTypes.Type(value = ExportAccessControl.class, name = "ExportAccessControl"),
    @JsonSubTypes.Type(value = ExportColumnMask.class, name = "ExportColumnMask"),
    @JsonSubTypes.Type(value = ExportRowFilter.class, name = "ExportRowFilter")
})
public interface ExportedItem {
}
