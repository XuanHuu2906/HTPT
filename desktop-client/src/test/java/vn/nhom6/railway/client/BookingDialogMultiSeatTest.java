package vn.nhom6.railway.client;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vn.nhom6.railway.client.controller.BookingDialogController;
import vn.nhom6.railway.client.controller.SeatGridController;
import vn.nhom6.railway.client.network.BookTicketResponseDto;
import vn.nhom6.railway.client.network.BookingClient;
import vn.nhom6.railway.client.network.CancelTicketRequestDto;
import vn.nhom6.railway.client.network.CancelTicketResponseDto;
import vn.nhom6.railway.client.network.GetRequestResultResponseDto;
import vn.nhom6.railway.client.network.GetSeatsResponseDto;
import vn.nhom6.railway.client.viewmodel.BookingViewModel;
import vn.nhom6.railway.client.viewmodel.SeatViewModel;
import vn.nhom6.railway.protocol.dto.BookTicketRequestDto;
import vn.nhom6.railway.protocol.dto.GetSeatsRequestDto;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BookingDialogMultiSeatTest {

    @Test
    @DisplayName("Đặt 2 ghế (G01, G02) phải gửi tuần tự 2 lệnh BOOK_TICKET với 2 requestId khác nhau và cả 2 CONFIRMED")
    void bookTwoSeatsSequentiallyBothConfirmed() {
        List<BookTicketRequestDto> sentRequests = new ArrayList<>();
        BookingClient stubClient = new BookingClient() {
            @Override
            public CompletableFuture<GetSeatsResponseDto> getSeats(GetSeatsRequestDto request) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException());
            }

            @Override
            public CompletableFuture<BookTicketResponseDto> book(BookTicketRequestDto request) {
                sentRequests.add(request);
                String ticketId = "TCK-" + request.getSeatId();
                return CompletableFuture.completedFuture(new BookTicketResponseDto(
                        request.getRequestId(), "CONFIRMED", ticketId, request.getTripId(),
                        request.getSeatId(), null, (long) sentRequests.size(), false, null, "Đặt vé thành công"));
            }

            @Override
            public CompletableFuture<CancelTicketResponseDto> cancel(CancelTicketRequestDto request) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException());
            }

            @Override
            public CompletableFuture<GetRequestResultResponseDto> getRequestResult(String requestId) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException());
            }
        };

        BookingViewModel vm = new BookingViewModel(stubClient, null, null, null, 5000);
        vm.setSyncMode(true);

        BookingDialogController controller = new BookingDialogController();
        controller.setBookingViewModel(vm);
        controller.setSelectedSeats(List.of("G01", "G02"));
        controller.submitBooking("Nguyễn Văn A");

        assertEquals(2, sentRequests.size(), "Phải gửi đủ 2 lệnh BOOK_TICKET cho 2 ghế đã chọn");
        assertEquals("G01", sentRequests.get(0).getSeatId());
        assertEquals("G02", sentRequests.get(1).getSeatId());
        assertNotEquals(sentRequests.get(0).getRequestId(), sentRequests.get(1).getRequestId(),
                "Mỗi ghế phải có requestId riêng");

        Map<String, BookingOutcome> outcomes = controller.getSeatOutcomes();
        assertEquals(2, outcomes.size());
        assertTrue(outcomes.get("G01").isConfirmed());
        assertEquals("TCK-G01", outcomes.get("G01").getReferenceCode());
        assertTrue(outcomes.get("G02").isConfirmed());
        assertEquals("TCK-G02", outcomes.get("G02").getReferenceCode());
        assertTrue(controller.getOutcome().isPresent());
        assertTrue(controller.getOutcome().get().isConfirmed());

        SeatGridController sgc = new SeatGridController();
        sgc.getSeatViewModel("G01").setStatus(SeatViewModel.SeatStatus.SELECTED);
        sgc.getSeatViewModel("G02").setStatus(SeatViewModel.SeatStatus.SELECTED);
        sgc.handleBookingOutcomes(outcomes, controller.getOutcome().get(), "Nguyễn Văn A");

        assertEquals(SeatViewModel.SeatStatus.BOOKED, sgc.getSeatViewModel("G01").getStatus());
        assertEquals(SeatViewModel.SeatStatus.BOOKED, sgc.getSeatViewModel("G02").getStatus());
    }

    @Test
    @DisplayName("Đặt 2 ghế nhưng ghế thứ 2 bị REJECTED -> ghi nhận đúng kết quả riêng từng ghế")
    void bookTwoSeatsPartialRejection() {
        List<BookTicketRequestDto> sentRequests = new ArrayList<>();
        BookingClient stubClient = new BookingClient() {
            @Override
            public CompletableFuture<GetSeatsResponseDto> getSeats(GetSeatsRequestDto request) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException());
            }

            @Override
            public CompletableFuture<BookTicketResponseDto> book(BookTicketRequestDto request) {
                sentRequests.add(request);
                if ("G01".equals(request.getSeatId())) {
                    return CompletableFuture.completedFuture(new BookTicketResponseDto(
                            request.getRequestId(), "CONFIRMED", "TCK-G01", request.getTripId(),
                            "G01", null, 1L, false, null, "Đặt vé thành công"));
                }
                return CompletableFuture.completedFuture(new BookTicketResponseDto(
                        request.getRequestId(), "REJECTED", null, request.getTripId(),
                        request.getSeatId(), "SEAT_ALREADY_BOOKED", null, false, null, "Ghế đã được đặt"));
            }

            @Override
            public CompletableFuture<CancelTicketResponseDto> cancel(CancelTicketRequestDto request) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException());
            }

            @Override
            public CompletableFuture<GetRequestResultResponseDto> getRequestResult(String requestId) {
                return CompletableFuture.failedFuture(new UnsupportedOperationException());
            }
        };

        BookingViewModel vm = new BookingViewModel(stubClient, null, null, null, 5000);
        vm.setSyncMode(true);

        BookingDialogController controller = new BookingDialogController();
        controller.setBookingViewModel(vm);
        controller.setSelectedSeats(List.of("G01", "G02"));
        controller.submitBooking("Trần Thị B");

        assertEquals(2, sentRequests.size());
        Map<String, BookingOutcome> outcomes = controller.getSeatOutcomes();
        assertTrue(outcomes.get("G01").isConfirmed());
        assertTrue(outcomes.get("G02").isRejected());
        assertEquals("SEAT_ALREADY_BOOKED", outcomes.get("G02").getReasonCode());
    }
}
