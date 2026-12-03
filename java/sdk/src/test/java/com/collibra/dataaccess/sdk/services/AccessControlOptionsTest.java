package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.types.AccessControlFilterInput;
import com.collibra.dataaccess.sdk.types.AccessControlOrderByInput;
import com.collibra.dataaccess.sdk.types.AccessWhatOrderByInput;
import com.collibra.dataaccess.sdk.types.Sort;

class AccessControlOptionsTest {
    @Test
    void updateOptionsDefaultToNoOverride() {
        assertThat(UpdateAccessControlOptions.builder().build().isOverrideLocks())
                .isFalse();
        assertThat(UpdateAccessControlOptions.builder().overrideLocks().build().isOverrideLocks())
                .isTrue();
        assertThat(UpdateAccessControlOptions.withOverrideLocks().isOverrideLocks())
                .isTrue();
    }

    @Test
    void orderAccumulatesAcrossCalls() {
        var first = new AccessControlOrderByInput();
        var second = new AccessControlOrderByInput();
        var options = AccessControlListOptions.builder()
                .order(first)
                .order(second)
                .filter(new AccessControlFilterInput())
                .build();

        assertThat(options.getOrder()).containsExactly(first, second);
        assertThat(options.getFilter()).isNotNull();
    }

    @Test
    void defaultsAreEmpty() {
        assertThat(AccessControlListOptions.builder().build().getOrder()).isEmpty();
        assertThat(AccessControlListOptions.builder().build().getFilter()).isNull();
        assertThat(AccessControlWhoListOptions.builder().build().getOrder()).isEmpty();
        assertThat(AccessControlWhatListOptions.builder().build().getFilter()).isNull();
        assertThat(AccessControlWhatAccessControlListOptions.builder().build().getFilter())
                .isNull();
    }

    @Test
    void abacScopeOptionsKeepSearchAndOrder() {
        var order = new AccessWhatOrderByInput();
        order.setName(Sort.Asc);
        var options = AccessControlAbacWhatScopeListOptions.builder()
                .search("x")
                .order(order)
                .build();

        assertThat(options.getSearch()).isEqualTo("x");
        assertThat(options.getOrder()).containsExactly(order);
        assertThat(AccessControlAbacWhatScopeListOptions.builder().build().getSearch())
                .isNull();
    }
}
