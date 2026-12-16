package vn.nhom6.railway.protocol.dto;

import java.util.Map;
import java.util.Set;

/** Seat availability as last applied on one node. Only suitable for display. */
public record LocalSeatsResponseDto(String tripId, String nodeId, Map<String, String> seats,
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        boolean queueEnabled) {
    public LocalSeatsResponseDto(String tripId, String nodeId, Map<String, String> seats) {
        this(tripId, nodeId, seats, false);
    }
    public LocalSeatsResponseDto {
        if (!GetSeatsRequestDto.DEFAULT_TRIP_ID.equals(tripId) || nodeId == null || nodeId.isBlank()) {
            throw new IllegalArgumentException("Invalid local snapshot source");
        }
        seats = Map.copyOf(seats);
        if (seats.size() != GetSeatsResponseDto.EXPECTED_SEAT_COUNT) {
            throw new IllegalArgumentException("Expected ten local seats");
        }
        for (var entry : seats.entrySet()) {
            if (!entry.getKey().matches("G(0[1-9]|10)") || !Set.of("AVAILABLE", "BOOKED").contains(entry.getValue())) {
                throw new IllegalArgumentException("Invalid local seat state");
            }
        }
    }
}
