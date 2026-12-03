package com.collibra.dataaccess.sdk.services;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.types.DataSourceFilterInput;

class DataSourceOptionsTest {
    @Test
    void noOptionsGivesNoFilter() {
        assertThat(new DataSourceListOptions().listFilter()).isNull();
    }

    @Test
    void searchOnly() {
        var filter = new DataSourceListOptions().search("my search").listFilter();

        assertThat(filter).isNotNull();
        assertThat(filter.getSearch()).isEqualTo("my search");
        assertThat(filter.getParent()).isNull();
    }

    @Test
    void filterOnly() {
        var given = DataSourceFilterInput.newBuilder()._parent("parent-id").build();

        assertThat(new DataSourceListOptions().filter(given).listFilter()).isSameAs(given);
    }

    @Test
    void searchIsMergedIntoTheFilter() {
        var given = DataSourceFilterInput.newBuilder()._parent("parent-id").build();

        var filter =
                new DataSourceListOptions().filter(given).search("my search").listFilter();

        assertThat(filter.getParent()).isEqualTo("parent-id");
        assertThat(filter.getSearch()).isEqualTo("my search");
    }

    @Test
    void searchOverridesTheSearchOfTheFilter() {
        var given = DataSourceFilterInput.newBuilder().search("other search").build();

        var filter =
                new DataSourceListOptions().filter(given).search("my search").listFilter();

        assertThat(filter.getSearch()).isEqualTo("my search");
        assertThat(filter.getParent()).isNull();
    }

    @Test
    void listFilterDoesNotModifyTheGivenFilter() {
        var given = DataSourceFilterInput.newBuilder()._parent("parent-id").build();

        var filter =
                new DataSourceListOptions().filter(given).search("my search").listFilter();

        assertThat(filter.getSearch()).isEqualTo("my search");
        assertThat(given.getSearch())
                .as("the filter passed by the caller is not modified")
                .isNull();
    }
}
