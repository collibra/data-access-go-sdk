package com.collibra.dataaccess.sdk.services;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import com.collibra.dataaccess.sdk.types.AccessControlFilterInput;
import com.collibra.dataaccess.sdk.types.AccessControlOrderByInput;

/** Options for {@link AccessControlClient#listAccessControls}. */
public final class AccessControlListOptions {
    private final List<AccessControlOrderByInput> order;
    private final AccessControlFilterInput filter;

    private AccessControlListOptions(Builder builder) {
        this.order = List.copyOf(builder.order);
        this.filter = builder.filter;
    }

    /** Creates a builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** The requested ordering; empty for the server default. */
    public List<AccessControlOrderByInput> getOrder() {
        return order;
    }

    /** The filter, or {@code null} for none. */
    public AccessControlFilterInput getFilter() {
        return filter;
    }

    /** Builds {@link AccessControlListOptions}. */
    public static final class Builder {
        private final List<AccessControlOrderByInput> order = new ArrayList<>();
        private AccessControlFilterInput filter;

        private Builder() {}

        /** Appends orderings to the ones already specified. */
        public Builder order(AccessControlOrderByInput... input) {
            order.addAll(Arrays.asList(input));
            return this;
        }

        /** Sets the filter. */
        public Builder filter(AccessControlFilterInput input) {
            this.filter = input;
            return this;
        }

        /** Builds the options. */
        public AccessControlListOptions build() {
            return new AccessControlListOptions(this);
        }
    }
}
