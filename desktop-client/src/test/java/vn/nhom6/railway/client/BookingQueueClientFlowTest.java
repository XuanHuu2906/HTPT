package vn.nhom6.railway.client;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import vn.nhom6.railway.client.network.BookTicketResponseDto;
import vn.nhom6.railway.client.network.BookingClient;
import vn.nhom6.railway.client.network.CancelTicketRequestDto;
import vn.nhom6.railway.client.network.CancelTicketResponseDto;
import vn.nhom6.railway.client.network.GetRequestResultResponseDto;
import vn.nhom6.railway.client.network.GetSeatsResponseDto;
import vn.nhom6.railway.client.network.JournalingBookingClient;
import vn.nhom6.railway.client.storage.PendingEntry;
import vn.nhom6.railway.client.storage.PendingState;
import vn.nhom6.railway.client.storage.PersistentPendingJournal;
import vn.nhom6.railway.client.viewmodel.PendingRequestsViewModel;
import vn.nhom6.railway.protocol.dto.BookTicketRequestDto;
import vn.nhom6.railway.protocol.dto.GetSeatsRequestDto;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BookingQueueClientFlowTest {

    @Test
    @DisplayName("Queued BOOK_TICKET and CANCEL_TICKET persist queueNumber across restart and emit resolution notices")
    void queuedBookAndCancelPersistAndResolveWithNotice(@TempDir Path tempDir) throws Exception {
        Map<String, GetRequestResultResponseDto> lookupResults = new ConcurrentHashMap<>();
        BookingClient stub = new BookingClient() {
            @Override
            public CompletableFuture<GetSeatsResponseDto> getSeats(GetSeatsRequestDto request) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException());
            }

            @Override
            public CompletableFuture<BookTicketResponseDto> book(BookTicketRequestDto request) {
                return CompletableFuture.completedFuture(new BookTicketResponseDto(
                        request.getRequestId(), "QUEUED", null, request.getTripId(), request.getSeatId(),
                        null, null, false, null, "QUEUED", 1L));
            }

            @Override
            public CompletableFuture<CancelTicketResponseDto> cancel(CancelTicketRequestDto request) {
                return CompletableFuture.completedFuture(new CancelTicketResponseDto(
                        request.getRequestId(), "QUEUED", request.getTicketId(),
                        null, null, false, null, "QUEUED", 2L));
            }

            @Override
            public CompletableFuture<GetRequestResultResponseDto> getRequestResult(String requestId) {
                return CompletableFuture.completedFuture(lookupResults.get(requestId));
            }
        };

        String bookId = UUID.randomUUID().toString();
        String cancelId = UUID.randomUUID().toString();

        // Phase 1: Submit while degraded -> persisted as QUEUED #1 and #2, then close app/journal
        try (PersistentPendingJournal journal = new PersistentPendingJournal(tempDir);
             JournalingBookingClient client = new JournalingBookingClient(stub, journal)) {
            var bookRes = client.book(new BookTicketRequestDto(bookId, "SE-001", "G05", "An Nguyen"), true)
                    .get(3, TimeUnit.SECONDS);
            assertTrue(bookRes.isQueued());
            assertEquals(1L, bookRes.getQueueNumber());

            var cancelRes = client.cancel(new CancelTicketRequestDto(cancelId, "TK-001"), true)
                    .get(3, TimeUnit.SECONDS);
            assertTrue(cancelRes.isQueued());
            assertEquals(2L, cancelRes.getQueueNumber());

            PendingEntry bookEntry = journal.get(bookId).orElseThrow();
            assertEquals(PendingState.QUEUED, bookEntry.getState());
            assertEquals(1L, bookEntry.getQueueNumber());

            PendingEntry cancelEntry = journal.get(cancelId).orElseThrow();
            assertEquals(PendingState.QUEUED, cancelEntry.getState());
            assertEquals(2L, cancelEntry.getQueueNumber());
        }

        // Phase 2: Reopen journal after cluster recovers -> reconcile via PendingRequestsViewModel
        lookupResults.put(bookId, new GetRequestResultResponseDto(
                bookId, "APPLIED_REJECTED", "BOOK_TICKET", null, "SEAT_ALREADY_BOOKED", 15L, false));
        lookupResults.put(cancelId, new GetRequestResultResponseDto(
                cancelId, "APPLIED_SUCCESS", "CANCEL_TICKET", "TK-001", null, 16L, false));

        List<PendingRequestsViewModel.QueueResolutionNotice> notices = new ArrayList<>();
        try (PersistentPendingJournal reopened = new PersistentPendingJournal(tempDir);
             JournalingBookingClient client = new JournalingBookingClient(stub, reopened)) {
            PendingRequestsViewModel vm = new PendingRequestsViewModel(client);
            vm.setOnQueuedResolved(notices::add);

            assertEquals(2, vm.getPendingItems().size());
            for (var item : List.copyOf(vm.getPendingItems())) {
                vm.checkResult(item).get(3, TimeUnit.SECONDS);
            }

            assertEquals(PendingState.RESOLVED, reopened.get(bookId).orElseThrow().getState());
            assertEquals("REJECTED", reopened.get(bookId).orElseThrow().getFinalOutcome());
            assertEquals(PendingState.RESOLVED, reopened.get(cancelId).orElseThrow().getState());
            assertEquals("CONFIRMED", reopened.get(cancelId).orElseThrow().getFinalOutcome());

            assertEquals(2, notices.size());
            var bookNotice = notices.stream().filter(n -> bookId.equals(n.requestId())).findFirst().orElseThrow();
            assertFalse(bookNotice.isConfirmed());
            assertTrue(bookNotice.summaryText().contains("#1"));
            assertTrue(bookNotice.summaryText().contains("Ghế đã có người đặt trước"));

            var cancelNotice = notices.stream().filter(n -> cancelId.equals(n.requestId())).findFirst().orElseThrow();
            assertTrue(cancelNotice.isConfirmed());
            assertTrue(cancelNotice.summaryText().contains("#2"));
            assertTrue(cancelNotice.summaryText().contains("TK-001"));
        }
    }
}
