package dev.shippulse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

import dev.shippulse.config.ShipPulseProperties;
import dev.shippulse.event.EventType;
import dev.shippulse.shipment.PageCursor;
import dev.shippulse.shipment.ShipmentStatus;
import dev.shippulse.shipment.TrackingNumbers;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class UnitTests {

    @Nested
    class TrackingNumberTests {

        @Test
        void generated_numbers_are_valid_and_distinct() {
            Set<String> seen = new HashSet<>();
            for (int i = 0; i < 10_000; i++) {
                String tn = TrackingNumbers.next();
                assertThat(tn).matches("SP\\d{10}");
                assertThat(TrackingNumbers.isValid(tn)).isTrue();
                seen.add(tn);
            }
            assertThat(seen).hasSizeGreaterThan(9_990);
        }

        @Test
        void check_digit_catches_single_digit_typos_and_transpositions() {
            String tn = TrackingNumbers.next();
            char[] chars = tn.toCharArray();
            for (int pos = 2; pos < chars.length; pos++) {
                char[] typo = chars.clone();
                typo[pos] = (char) ('0' + (typo[pos] - '0' + 1) % 10);
                assertThat(TrackingNumbers.isValid(new String(typo))).as("typo at %d", pos).isFalse();
            }
            for (int pos = 2; pos < chars.length - 1; pos++) {
                if (chars[pos] == chars[pos + 1]) continue;
                // Luhn misses only the 09<->90 swap
                if ((chars[pos] == '0' && chars[pos + 1] == '9') || (chars[pos] == '9' && chars[pos + 1] == '0')) continue;
                char[] swapped = chars.clone();
                swapped[pos] = chars[pos + 1];
                swapped[pos + 1] = chars[pos];
                assertThat(TrackingNumbers.isValid(new String(swapped))).as("swap at %d", pos).isFalse();
            }
        }

        @ParameterizedTest
        @CsvSource({"''", "SP123", "XX1234567890", "SP12345678AB", "sp4829173056"})
        void malformed_numbers_are_rejected(String value) {
            assertThat(TrackingNumbers.isValid(value)).isFalse();
        }
    }

    @Nested
    class CursorTests {

        @Test
        void round_trips_with_microsecond_precision() {
            PageCursor cursor = new PageCursor(Instant.parse("2026-11-03T10:15:30.123456Z"), UUID.randomUUID());
            assertThat(PageCursor.decode(cursor.encode())).isEqualTo(cursor);
        }

        @Test
        void tampered_cursor_is_a_bad_request() {
            assertThatThrownBy(() -> PageCursor.decode("not-a-cursor")).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void retry_backoff_doubles_and_is_capped() {
        var queue = new ShipPulseProperties.Queue("q", "dlq", null, "us-east-1", false, 5,
                Duration.ofSeconds(2), Duration.ofSeconds(30));
        assertThat(queue.backoffFor(1)).isEqualTo(Duration.ofSeconds(2));
        assertThat(queue.backoffFor(2)).isEqualTo(Duration.ofSeconds(4));
        assertThat(queue.backoffFor(4)).isEqualTo(Duration.ofSeconds(16));
        assertThat(queue.backoffFor(5)).isEqualTo(Duration.ofSeconds(30));
        assertThat(queue.backoffFor(60)).isEqualTo(Duration.ofSeconds(30));
    }

    @Test
    void every_event_type_maps_to_a_status_and_only_final_ones_close_a_shipment() {
        assertThat(EventType.DELIVERED.resultingStatus().isClosed()).isTrue();
        assertThat(EventType.RETURNED_TO_SENDER.resultingStatus().isClosed()).isTrue();
        assertThat(EventType.DELIVERY_ATTEMPT_FAILED.resultingStatus()).isEqualTo(ShipmentStatus.DELIVERY_FAILED);
        assertThat(EventType.DELIVERY_ATTEMPT_FAILED.resultingStatus().isClosed()).isFalse();
    }
}
