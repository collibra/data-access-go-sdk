package com.collibra.dataaccess.sdk.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.collibra.dataaccess.sdk.internal.Pagination.Item;
import com.collibra.dataaccess.sdk.internal.Pagination.Page;

class PaginationTest {
    @Test
    void followsCursorsAndSkipsNullItems() {
        List<String> cursorsSeen = new ArrayList<>();
        var stream = Pagination.<String, String>stream(
                cursor -> {
                    cursorsSeen.add(cursor);
                    return cursor == null ? new Page<>(true, List.of("a", "skip")) : new Page<>(false, List.of("b"));
                },
                edge -> new Item<>("c-" + edge, edge.equals("skip") ? null : edge));

        assertThat(stream).containsExactly("a", "b");
        assertThat(cursorsSeen).containsExactly(null, "c-skip");
    }

    @Test
    void isLazy() {
        List<String> cursorsSeen = new ArrayList<>();
        var first = Pagination.<String, String>stream(
                        cursor -> {
                            cursorsSeen.add(cursor);
                            return new Page<>(true, List.of("x", "y"));
                        },
                        edge -> new Item<>(edge, edge))
                .findFirst();

        assertThat(first).contains("x");
        assertThat(cursorsSeen).hasSize(1);
    }

    @Test
    void stopsAtAnEmptyPageEvenIfItClaimsThereIsMore() {
        List<String> cursorsSeen = new ArrayList<>();
        var stream = Pagination.<String, String>stream(
                cursor -> {
                    cursorsSeen.add(cursor);
                    return cursor == null ? new Page<>(true, List.of("a")) : new Page<>(true, List.<String>of());
                },
                edge -> new Item<>(edge, edge));

        assertThat(stream).containsExactly("a");
        assertThat(cursorsSeen).containsExactly(null, "a");
    }
}
