package com.collibra.dataaccess.sdk.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.exception.ClientException;
import com.collibra.dataaccess.sdk.internal.Pagination.Item;
import com.collibra.dataaccess.sdk.internal.Pagination.Page;

/** Mirrors {@code TestPaginationExecutor} in internal/pagination_test.go. */
class PaginationExecutorTest {
    /** Pages of three edges (0-2, 3-5) followed by a last page of two (6-7), as in the Go test. */
    private static Page<Integer> loadPage(String cursor) {
        int pageNr = cursor == null ? 0 : Integer.parseInt(cursor) / 3 + 1;
        int offset = 3 * pageNr;
        return pageNr < 2
                ? new Page<>(true, List.of(offset, offset + 1, offset + 2))
                : new Page<>(false, List.of(offset, offset + 1));
    }

    private static Item<String> toItem(Integer edge) {
        return new Item<>(Integer.toString(edge), "item " + edge);
    }

    @Test
    void success() {
        var items = Pagination.stream(PaginationExecutorTest::loadPage, PaginationExecutorTest::toItem);

        assertThat(items)
                .containsExactly("item 0", "item 1", "item 2", "item 3", "item 4", "item 5", "item 6", "item 7");
    }

    @Test
    void loadPageError() {
        var expected = new IllegalStateException("loadPage error");
        var received = new ArrayList<String>();

        assertThatThrownBy(() -> Pagination.<String, Integer>stream(
                                cursor -> {
                                    throw expected;
                                },
                                edge -> new Item<>(null, null))
                        .forEach(received::add))
                .isSameAs(expected);
        assertThat(received).isEmpty();
    }

    @Test
    void edgeFnError() {
        var expected = new IllegalStateException("edgeFn error");
        var received = new ArrayList<String>();
        Function<Integer, Item<String>> failing = edge -> {
            throw expected;
        };

        assertThatThrownBy(() -> Pagination.stream(cursor -> new Page<>(true, List.of(1, 2, 3)), failing)
                        .forEach(received::add))
                .isSameAs(expected);
        assertThat(received).isEmpty();
    }

    /** Go cancels the context after five items; Java interrupts the thread. */
    @Test
    void executorCancel() {
        var items = new ArrayList<String>();

        try {
            assertThatThrownBy(() -> Pagination.stream(PaginationExecutorTest::loadPage, PaginationExecutorTest::toItem)
                            .forEach(item -> {
                                items.add(item);
                                if (items.size() == 5) {
                                    Thread.currentThread().interrupt();
                                }
                            }))
                    .isInstanceOf(ClientException.class)
                    .hasCauseInstanceOf(InterruptedException.class);
            assertThat(items).containsExactly("item 0", "item 1", "item 2", "item 3", "item 4");
        } finally {
            Thread.interrupted();
        }
    }
}
