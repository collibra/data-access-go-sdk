package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import com.collibra.dataaccess.sdk.types.AccessWhatFilterInput;
import com.collibra.dataaccess.sdk.types.AccessWhatOrderByInput;

/** Options for {@link AccessControlClient#getAccessControlWhatDataObjectList}. */
public final class AccessControlWhatListOptions {
    private final List<AccessWhatOrderByInput> order;
    private final AccessWhatFilterInput filter;

    private AccessControlWhatListOptions(Builder builder) {
        this.order = List.copyOf(builder.order);
        this.filter = builder.filter;
    }

    /** Creates a builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** The requested ordering; empty for the server default. */
    public List<AccessWhatOrderByInput> getOrder() {
        return order;
    }

    /** The filter, or {@code null} for none. */
    public AccessWhatFilterInput getFilter() {
        return filter;
    }

    /** Builds {@link AccessControlWhatListOptions}. */
    public static final class Builder {
        private final List<AccessWhatOrderByInput> order = new ArrayList<>();
        private AccessWhatFilterInput filter;

        private Builder() {}

        /** Appends orderings to the ones already specified. */
        public Builder order(AccessWhatOrderByInput... input) {
            order.addAll(Arrays.asList(input));
            return this;
        }

        /** Sets the filter. */
        public Builder filter(AccessWhatFilterInput input) {
            this.filter = input;
            return this;
        }

        /** Builds the options. */
        public AccessControlWhatListOptions build() {
            return new AccessControlWhatListOptions(this);
        }
    }
}
