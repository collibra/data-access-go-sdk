package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import com.collibra.dataaccess.sdk.types.AccessControlWhatAccessControlFilterInput;
import com.collibra.dataaccess.sdk.types.AccessWhatOrderByInput;

/** Options for {@link AccessControlClient#getAccessControlWhatAccessControlList}. */
public final class AccessControlWhatAccessControlListOptions {
    private final List<AccessWhatOrderByInput> order;
    private final AccessControlWhatAccessControlFilterInput filter;

    private AccessControlWhatAccessControlListOptions(Builder builder) {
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
    public AccessControlWhatAccessControlFilterInput getFilter() {
        return filter;
    }

    /** Builds {@link AccessControlWhatAccessControlListOptions}. */
    public static final class Builder {
        private final List<AccessWhatOrderByInput> order = new ArrayList<>();
        private AccessControlWhatAccessControlFilterInput filter;

        private Builder() {}

        /** Appends orderings to the ones already specified. */
        public Builder order(AccessWhatOrderByInput... input) {
            order.addAll(Arrays.asList(input));
            return this;
        }

        /** Sets the filter. */
        public Builder filter(AccessControlWhatAccessControlFilterInput input) {
            this.filter = input;
            return this;
        }

        /** Builds the options. */
        public AccessControlWhatAccessControlListOptions build() {
            return new AccessControlWhatAccessControlListOptions(this);
        }
    }
}
