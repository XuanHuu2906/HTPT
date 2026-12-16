package vn.nhom6.railway.client.controller;

import javafx.animation.PauseTransition;
import javafx.application.Platform;
import javafx.beans.value.ChangeListener;
import javafx.beans.property.BooleanProperty;
import javafx.beans.property.SimpleBooleanProperty;
import javafx.fxml.FXML;
import javafx.scene.control.Button;
import javafx.scene.control.Label;
import javafx.scene.control.ProgressIndicator;
import javafx.scene.control.TextField;
import javafx.stage.Stage;
import javafx.util.Duration;
import vn.nhom6.railway.client.BookingFormValidator;
import vn.nhom6.railway.client.BookingOutcome;
import vn.nhom6.railway.client.ClientFactory;
import vn.nhom6.railway.client.viewmodel.BookingViewModel;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Controller điều khiển hộp thoại Xác nhận đặt vé (TASK D03/D04/D17/D28).
 */
public class BookingDialogController {

    @FXML
    private Label dialogModeBadgeLabel;

    @FXML
    private Label selectedSeatsSummaryLabel;

    @FXML
    private TextField passengerNameField;

    @FXML
    private Label charCountLabel;

    @FXML
    private Label errorLabel;

    @FXML
    private Button cancelBtn;

    @FXML
    private Button confirmBtn;

    @FXML
    private Label statusLabel;

    @FXML
    private ProgressIndicator progressIndicator;

    private BookingViewModel bookingViewModel = ClientFactory.getBookingViewModel();
    private BookingViewModel boundViewModel = null;
    private ChangeListener<Boolean> busyListener;
    private ChangeListener<BookingViewModel.UiState> uiStateListener;
    private ChangeListener<Number> waitingSecondsListener;
    private List<String> selectedSeats = new ArrayList<>();
    private BookingOutcome outcome = null;
    private final Map<String, BookingOutcome> seatOutcomes = new LinkedHashMap<>();
    private Stage dialogStage;
    private boolean isSubmitting = false;
    private final BooleanProperty readOnlySeats = new SimpleBooleanProperty(false);

    BooleanProperty readOnlySeatsProperty() {
        return readOnlySeats;
    }

    @FXML
    public void initialize() {
        try {
            vn.nhom6.railway.client.network.ClientConfig cfg = vn.nhom6.railway.client.network.ClientConfig.loadDefault();
            if (dialogModeBadgeLabel != null && cfg.isReleaseMode()) {
                dialogModeBadgeLabel.getStyleClass().removeAll("badge-cluster-mode", "badge-release-mode", "badge-mock");
                dialogModeBadgeLabel.setText("RELEASE");
                dialogModeBadgeLabel.getStyleClass().add("badge-release-mode");
            }
        } catch (Exception ignored) {
        }

        if (errorLabel != null) {
            errorLabel.setText("");
            errorLabel.setVisible(false);
            errorLabel.setManaged(false);
        }

        if (charCountLabel != null) {
            charCountLabel.setText("0/" + BookingFormValidator.NAME_MAX_LENGTH);
            setCharCountStyleClass("char-count-normal");
        }

        if (confirmBtn != null) {
            confirmBtn.setDisable(true);
        }

        if (statusLabel != null) {
            statusLabel.setText("");
        }

        if (progressIndicator != null) {
            progressIndicator.setVisible(false);
            progressIndicator.setManaged(false);
        }

        // Lắng nghe thay đổi trên ô nhập họ tên
        if (passengerNameField != null) {
            passengerNameField.textProperty().addListener((obs, oldVal, newVal) -> handleNameChanged(newVal));
        }

        readOnlySeats.addListener((obs, oldValue, newValue) ->
                handleNameChanged(passengerNameField != null ? passengerNameField.getText() : ""));
        bindViewModel();
    }

    /**
     * Cung cấp BookingViewModel tùy biến (phục vụ unit test / mock dependency
     * injection).
     */
    public void setBookingViewModel(BookingViewModel bookingViewModel) {
        if (bookingViewModel != null) {
            this.bookingViewModel = bookingViewModel;
            bindViewModel();
        }
    }

    private void unbindViewModel() {
        if (boundViewModel == null) {
            return;
        }
        if (busyListener != null) {
            boundViewModel.busyProperty().removeListener(busyListener);
        }
        if (uiStateListener != null) {
            boundViewModel.uiStateProperty().removeListener(uiStateListener);
        }
        if (waitingSecondsListener != null) {
            boundViewModel.waitingDurationSecondsProperty().removeListener(waitingSecondsListener);
        }
        boundViewModel = null;
    }

    private void bindViewModel() {
        unbindViewModel();
        if (bookingViewModel == null) {
            return;
        }
        boundViewModel = bookingViewModel;

        busyListener = (obs, oldV, isBusy) -> {
            boolean locked = Boolean.TRUE.equals(isBusy) || isSubmitting;
            if (cancelBtn != null) {
                cancelBtn.setDisable(locked);
            }
            if (passengerNameField != null) {
                passengerNameField.setDisable(locked);
            }
            if (locked && confirmBtn != null) {
                confirmBtn.setDisable(true);
            } else if (!locked) {
                String currentName = (passengerNameField != null) ? passengerNameField.getText() : "";
                handleNameChanged(currentName);
            }
        };
        bookingViewModel.busyProperty().addListener(busyListener);

        uiStateListener = (obs, oldState, newState) -> {
            if (newState == BookingViewModel.UiState.SUBMITTING) {
                if (progressIndicator != null) {
                    progressIndicator.setVisible(true);
                    progressIndicator.setManaged(true);
                }
                if (statusLabel != null) {
                    statusLabel.getStyleClass().removeAll(
                            "booking-status-submitting", "booking-status-confirmed", "booking-status-rejected",
                            "booking-status-unknown", "status-error", "status-disconnected");
                    statusLabel.getStyleClass().add("booking-status-submitting");
                    statusLabel.setText("Đang chờ Node xác nhận... (requestId: " + bookingViewModel.getCurrentRequestId() + ")");
                }
            } else {
                if (progressIndicator != null) {
                    progressIndicator.setVisible(false);
                    progressIndicator.setManaged(false);
                }
            }
        };
        bookingViewModel.uiStateProperty().addListener(uiStateListener);

        waitingSecondsListener = (obs, oldV, newSeconds) -> {
            if (bookingViewModel.getUiState() == BookingViewModel.UiState.SUBMITTING && statusLabel != null) {
                statusLabel.setText("Đang chờ Node xác nhận... (" + newSeconds + "s) [requestId: " +
                        bookingViewModel.getCurrentRequestId() + "]");
            }
        };
        bookingViewModel.waitingDurationSecondsProperty().addListener(waitingSecondsListener);
    }

    /**
     * Gắn tham chiếu Stage của hộp thoại để quản lý đóng mở và sự kiện nút X.
     */
    public void setDialogStage(Stage dialogStage) {
        this.dialogStage = dialogStage;
        if (dialogStage != null) {
            // Đóng bằng nút X có cùng hành vi như nhấn nút Hủy
            dialogStage.setOnCloseRequest(event -> onCancel());
        }
    }

    /**
     * Thiết lập danh sách ghế đã chọn từ D02/D04.
     *
     * @param seats danh sách mã ghế
     */
    public void setSelectedSeats(List<String> seats) {
        this.selectedSeats = (seats != null) ? new ArrayList<>(seats) : new ArrayList<>();
        if (selectedSeatsSummaryLabel != null) {
            selectedSeatsSummaryLabel.getStyleClass().removeAll("summary-seats-empty", "summary-seats-selected");
            if (this.selectedSeats.isEmpty()) {
                selectedSeatsSummaryLabel.setText("(Chưa có ghế nào)");
                selectedSeatsSummaryLabel.getStyleClass().add("summary-seats-empty");
            } else {
                selectedSeatsSummaryLabel.setText(
                        String.join(", ", this.selectedSeats) + " (Tổng: " + this.selectedSeats.size() + " ghế)");
                selectedSeatsSummaryLabel.getStyleClass().add("summary-seats-selected");
            }
        }
        // Tái đánh giá tính hợp lệ của form
        String currentName = (passengerNameField != null) ? passengerNameField.getText() : "";
        handleNameChanged(currentName);
    }

    /**
     * Xử lý kiểm tra tính hợp lệ khi người dùng gõ vào ô họ tên.
     */
    private void handleNameChanged(String rawName) {
        if (isSubmitting) {
            return;
        }

        int len = (rawName == null) ? 0 : rawName.length();
        if (charCountLabel != null) {
            charCountLabel.setText(len + "/" + BookingFormValidator.NAME_MAX_LENGTH);
            if (len > BookingFormValidator.NAME_MAX_LENGTH) {
                setCharCountStyleClass("char-count-error");
            } else {
                setCharCountStyleClass("char-count-normal");
            }
        }

        // Kiểm tra họ tên
        BookingFormValidator.ValidationResult nameResult = BookingFormValidator.validateName(rawName);
        // Kiểm tra danh sách ghế
        BookingFormValidator.ValidationResult seatsResult = BookingFormValidator.validateSeats(selectedSeats);

        if (readOnlySeats.get()) {
            showError("Chỉ xem sơ đồ ghế. Vui lòng đợi cụm xác minh lại trước khi đặt vé.");
            if (confirmBtn != null) {
                confirmBtn.setDisable(true);
            }
        } else if (!nameResult.isValid()) {
            showError(nameResult.message());
            if (confirmBtn != null) {
                confirmBtn.setDisable(true);
            }
        } else if (!seatsResult.isValid()) {
            showError(seatsResult.message());
            if (confirmBtn != null) {
                confirmBtn.setDisable(true);
            }
        } else {
            hideError();
            if (confirmBtn != null) {
                confirmBtn.setDisable(false);
            }
        }
    }

    private void setCharCountStyleClass(String styleClass) {
        if (charCountLabel != null) {
            charCountLabel.getStyleClass().removeAll("char-count-normal", "char-count-error");
            charCountLabel.getStyleClass().add(styleClass);
        }
    }

    private void showError(String message) {
        if (errorLabel != null) {
            errorLabel.setText(message);
            errorLabel.setVisible(true);
            errorLabel.setManaged(true);
        }
    }

    private void hideError() {
        if (errorLabel != null) {
            errorLabel.setText("");
            errorLabel.setVisible(false);
            errorLabel.setManaged(false);
        }
    }

    /**
     * Xử lý khi nhấn nút "Xác nhận đặt vé".
     */
    @FXML
    public void onConfirm() {
        if (isSubmitting || (bookingViewModel != null && bookingViewModel.isBusy())) {
            return;
        }

        String rawName = (passengerNameField != null) ? passengerNameField.getText() : "";
        submitBooking(rawName);
    }

    /**
     * Thực thi luồng đặt tuần tự toàn bộ danh sách ghế đã chọn với họ tên truyền vào.
     */
    public void submitBooking(String rawName) {
        if (readOnlySeats.get() || isSubmitting || (bookingViewModel != null && bookingViewModel.isBusy())) {
            return;
        }
        BookingFormValidator.ValidationResult nameResult = BookingFormValidator.validateName(rawName);
        BookingFormValidator.ValidationResult seatsResult = BookingFormValidator.validateSeats(selectedSeats);

        if (!nameResult.isValid()) {
            showError(nameResult.message());
            return;
        }
        if (!seatsResult.isValid()) {
            showError(seatsResult.message());
            return;
        }

        // Khóa giao diện chống double-click
        isSubmitting = true;
        if (confirmBtn != null)
            confirmBtn.setDisable(true);
        if (cancelBtn != null)
            cancelBtn.setDisable(true);
        if (passengerNameField != null)
            passengerNameField.setDisable(true);

        if (statusLabel != null) {
            statusLabel.getStyleClass().removeAll(
                    "booking-status-submitting", "booking-status-confirmed", "booking-status-rejected",
                    "booking-status-unknown");
            statusLabel.getStyleClass().add("booking-status-submitting");
            statusLabel.setText("Đang gửi yêu cầu đặt vé...");
        }

        String normalizedName = BookingFormValidator.normalizeName(rawName);
        List<String> seatsToBook = selectedSeats.isEmpty() ? List.of("G01") : new ArrayList<>(selectedSeats);
        seatOutcomes.clear();
        this.outcome = null;

        bookSeatsSequentially(seatsToBook, 0, normalizedName);
    }

    private void bookSeatsSequentially(List<String> seatsToBook, int index, String normalizedName) {
        if (index >= seatsToBook.size()) {
            finalizeBatchBooking(seatsToBook);
            return;
        }

        String seatId = seatsToBook.get(index);
        if (statusLabel != null) {
            statusLabel.getStyleClass().removeAll(
                    "booking-status-submitting", "booking-status-confirmed", "booking-status-rejected",
                    "booking-status-unknown", "status-error", "status-disconnected");
            statusLabel.getStyleClass().add("booking-status-submitting");
            if (seatsToBook.size() > 1) {
                statusLabel.setText(String.format("Đang gửi yêu cầu đặt ghế %s (%d/%d)...",
                        seatId, index + 1, seatsToBook.size()));
            } else {
                statusLabel.setText("Đang gửi yêu cầu đặt vé ghế " + seatId + "...");
            }
        }

        try {
            // Gửi yêu cầu qua BookingViewModel (mỗi ghế 1 requestId riêng, bất đồng bộ, không treo UI)
            bookingViewModel.book("SE-001", seatId, normalizedName)
                    .whenComplete((result, throwable) -> runOnFx(() -> {
                        try {
                            BookingOutcome seatOutcome = toSeatOutcome(result, throwable);
                            seatOutcomes.put(seatId, seatOutcome);
                            bookSeatsSequentially(seatsToBook, index + 1, normalizedName);
                        } catch (Throwable ex) {
                            System.getLogger(BookingDialogController.class.getName())
                                    .log(System.Logger.Level.WARNING, "Lỗi xử lý kết quả đặt ghế " + seatId, ex);
                            seatOutcomes.put(seatId, BookingOutcome.unknown("Lỗi xử lý kết quả: " + ex.getMessage()));
                            finalizeBatchBooking(seatsToBook);
                        }
                    }));
        } catch (Throwable syncEx) {
            System.getLogger(BookingDialogController.class.getName())
                    .log(System.Logger.Level.WARNING, "Lỗi đồng bộ khi gửi đặt ghế " + seatId, syncEx);
            runOnFx(() -> {
                BookingOutcome seatOutcome = toSeatOutcome(null, syncEx);
                seatOutcomes.put(seatId, seatOutcome);
                bookSeatsSequentially(seatsToBook, index + 1, normalizedName);
            });
        }
    }

    private BookingOutcome toSeatOutcome(vn.nhom6.railway.client.network.BookTicketResponseDto result, Throwable throwable) {
        if (throwable != null) {
            ErrorPresentation presentation = ErrorPresentationMapper.mapThrowable(throwable, false);
            return BookingOutcome.unknown(presentation.message());
        }
        ErrorPresentation presentation = ErrorPresentationMapper.mapBookingResponse(result);
        if (result != null && result.isQueued()) {
            return new BookingOutcome(BookingOutcome.BookingStatus.UNKNOWN, "QUEUED",
                    result.getQueueNumber().toString(), presentation.message());
        }
        if (presentation.isConfirmed()) {
            return BookingOutcome.confirmed(result.getTicketId(), presentation.message());
        } else if (presentation.isRejected()) {
            return BookingOutcome.rejected(presentation.rawCode(), presentation.message());
        } else {
            return BookingOutcome.unknown(presentation.message());
        }
    }

    private void finalizeBatchBooking(List<String> seatsToBook) {
        if (seatsToBook.size() == 1) {
            String onlySeat = seatsToBook.get(0);
            BookingOutcome single = seatOutcomes.get(onlySeat);
            this.outcome = (single != null) ? single : BookingOutcome.unknown("Không nhận được phản hồi");
            ErrorPresentation presentation = toPresentation(this.outcome);
            showOutcomeAndAutoClose(presentation, this.outcome);
            return;
        }

        List<String> confirmedSeats = new ArrayList<>();
        List<String> confirmedTickets = new ArrayList<>();
        List<String> rejectedDetails = new ArrayList<>();
        List<String> unknownSeats = new ArrayList<>();
        List<String> queuedSeats = new ArrayList<>();
        String firstRejectCode = null;

        for (String seatId : seatsToBook) {
            BookingOutcome o = seatOutcomes.get(seatId);
            if (o != null && o.isConfirmed()) {
                confirmedSeats.add(seatId);
                if (o.getReferenceCode() != null && !o.getReferenceCode().isBlank()) {
                    confirmedTickets.add(o.getReferenceCode());
                }
            } else if (o != null && o.isRejected()) {
                if (firstRejectCode == null) {
                    firstRejectCode = o.getReasonCode();
                }
                String reason = (o.getReasonCode() != null && !o.getReasonCode().isBlank())
                        ? o.getReasonCode() : "REJECTED";
                rejectedDetails.add(seatId + " (" + reason + ")");
            } else {
                if (o != null && "QUEUED".equals(o.getReasonCode())) {
                    queuedSeats.add(seatId + " (#" + o.getReferenceCode() + ")");
                } else {
                    unknownSeats.add(seatId);
                }
            }
        }

        String refSummary = String.join(", ", confirmedTickets);
        String summaryMessage;
        if (!queuedSeats.isEmpty()) {
            summaryMessage = "Đã xếp hàng: " + String.join(", ", queuedSeats);
            if (!confirmedSeats.isEmpty()) summaryMessage += ". Đã xác nhận: " + String.join(", ", confirmedSeats);
            if (!rejectedDetails.isEmpty()) summaryMessage += ". Từ chối: " + String.join(", ", rejectedDetails);
            if (!unknownSeats.isEmpty()) summaryMessage += ". Chưa rõ: " + String.join(", ", unknownSeats);
            this.outcome = new BookingOutcome(BookingOutcome.BookingStatus.UNKNOWN, "QUEUED", null, summaryMessage);
        } else if (confirmedSeats.size() == seatsToBook.size()) {
            summaryMessage = String.format("Đặt thành công %d/%d ghế (%s). Mã vé: %s",
                    confirmedSeats.size(), seatsToBook.size(), String.join(", ", confirmedSeats), refSummary);
            this.outcome = BookingOutcome.confirmed(refSummary, summaryMessage);
        } else if (confirmedSeats.isEmpty() && unknownSeats.isEmpty()) {
            summaryMessage = "Đặt vé bị từ chối: " + String.join(", ", rejectedDetails);
            this.outcome = BookingOutcome.rejected(
                    firstRejectCode != null ? firstRejectCode : BookingOutcome.SEAT_ALREADY_BOOKED,
                    summaryMessage);
        } else if (confirmedSeats.isEmpty()) {
            summaryMessage = "Chưa xác định kết quả cho ghế: " + String.join(", ", unknownSeats);
            this.outcome = BookingOutcome.unknown(summaryMessage);
        } else {
            StringBuilder sb = new StringBuilder();
            sb.append(String.format("Đặt thành công %d/%d ghế (%s)",
                    confirmedSeats.size(), seatsToBook.size(), String.join(", ", confirmedSeats)));
            if (!rejectedDetails.isEmpty()) {
                sb.append(" | Từ chối: ").append(String.join(", ", rejectedDetails));
            }
            if (!unknownSeats.isEmpty()) {
                sb.append(" | Chưa rõ: ").append(String.join(", ", unknownSeats));
            }
            summaryMessage = sb.toString();
            if (!unknownSeats.isEmpty()) {
                this.outcome = BookingOutcome.unknown(summaryMessage);
            } else {
                this.outcome = BookingOutcome.confirmed(refSummary, summaryMessage);
            }
        }

        showOutcomeAndAutoClose(toPresentation(this.outcome), this.outcome);
    }

    private ErrorPresentation toPresentation(BookingOutcome result) {
        if (result == null) {
            return ErrorPresentationMapper.mapCode(ErrorPresentationMapper.CODE_TIMEOUT_UNKNOWN, null, false);
        }
        String customMsg = result.getMessage();
        if ("QUEUED".equals(result.getReasonCode())) {
            return new ErrorPresentation(PresentationKind.UNKNOWN, "Đã xếp hàng", customMsg,
                    ErrorPresentationMapper.STYLE_UNKNOWN, false, false, true,
                    "Có thể đóng ứng dụng sau khi nhận số thứ tự", "QUEUED", customMsg, false, null);
        }
        if (result.isConfirmed()) {
            String msg = (customMsg != null && !customMsg.isBlank())
                    ? (customMsg.startsWith("✓") ? customMsg : "✓ " + customMsg)
                    : "✓ Đặt vé thành công!";
            return new ErrorPresentation(
                    PresentationKind.CONFIRMED,
                    "Đặt vé thành công",
                    msg,
                    ErrorPresentationMapper.STYLE_CONFIRMED,
                    false,
                    false,
                    false,
                    "Xem thông tin vé trong mục 'Vé của tôi'",
                    "CONFIRMED",
                    customMsg,
                    false,
                    null);
        } else if (result.isRejected()) {
            ErrorPresentation base = ErrorPresentationMapper.mapCode(
                    result.getReasonCode() != null ? result.getReasonCode() : ErrorPresentationMapper.CODE_SEAT_ALREADY_BOOKED,
                    customMsg, false);
            if (customMsg != null && !customMsg.isBlank()) {
                return new ErrorPresentation(
                        PresentationKind.REJECTED,
                        base.title(),
                        customMsg.startsWith("✗") ? customMsg : "✗ " + customMsg,
                        ErrorPresentationMapper.STYLE_REJECTED,
                        base.retryable(),
                        base.needsSeatRefresh(),
                        base.showRequestId(),
                        base.suggestedAction(),
                        base.rawCode(),
                        customMsg,
                        false,
                        base.clientErrorKind());
            }
            return base;
        } else {
            ErrorPresentation base = ErrorPresentationMapper.mapCode(ErrorPresentationMapper.CODE_TIMEOUT_UNKNOWN, customMsg, false);
            if (customMsg != null && !customMsg.isBlank()) {
                return new ErrorPresentation(
                        PresentationKind.UNKNOWN,
                        base.title(),
                        customMsg,
                        ErrorPresentationMapper.STYLE_UNKNOWN,
                        base.retryable(),
                        base.needsSeatRefresh(),
                        base.showRequestId(),
                        base.suggestedAction(),
                        base.rawCode(),
                        customMsg,
                        false,
                        base.clientErrorKind());
            }
            return base;
        }
    }

    private void runOnFx(Runnable action) {
        if (Platform.isFxApplicationThread()) {
            action.run();
        } else {
            try {
                Platform.runLater(action);
            } catch (IllegalStateException e) {
                action.run();
            }
        }
    }

    /**
     * Hiển thị trạng thái kết quả trong dialog và tự động đóng sau một khoảng ngắn
     * để D02/D04 nhận kết quả.
     */
    public void showOutcomeAndAutoClose(BookingOutcome result) {
        showOutcomeAndAutoClose(toPresentation(result), result);
    }

    private void showOutcomeAndAutoClose(ErrorPresentation presentation, BookingOutcome result) {
        isSubmitting = false;
        if (progressIndicator != null) {
            progressIndicator.setVisible(false);
            progressIndicator.setManaged(false);
        }
        if (statusLabel != null && presentation != null) {
            statusLabel.getStyleClass().removeAll(
                    "booking-status-submitting", "booking-status-confirmed", "booking-status-rejected",
                    "booking-status-unknown", "status-error", "status-disconnected");
            statusLabel.getStyleClass().add(presentation.getBookingStatusClass());
            statusLabel.setText(presentation.message());
        }

        // Tự động đóng dialog sau 650ms để người dùng kịp đọc phản hồi
        if (dialogStage != null) {
            try {
                PauseTransition delay = new PauseTransition(Duration.millis(650));
                delay.setOnFinished(e -> closeDialogStage());
                delay.play();
            } catch (Throwable t) {
                System.getLogger(BookingDialogController.class.getName())
                        .log(System.Logger.Level.WARNING, "Không thể hẹn giờ đóng hộp thoại đặt vé", t);
                closeDialogStage();
            }
        }
    }

    /**
     * Xử lý khi nhấn nút "Hủy".
     * Đóng dialog, không trả kết quả và không đổi trạng thái ghế.
     */
    @FXML
    public void onCancel() {
        if (isSubmitting || (bookingViewModel != null && bookingViewModel.isBusy())) {
            return;
        }
        this.outcome = null;
        this.seatOutcomes.clear();
        closeDialogStage();
    }

    private void closeDialogStage() {
        isSubmitting = false;
        unbindViewModel();
        if (dialogStage != null) {
            dialogStage.close();
        }
    }

    /**
     * Cung cấp kết quả đặt vé cho D02/D04 sau khi hộp thoại đóng.
     *
     * @return {@link Optional} chứa {@link BookingOutcome} nếu đã xác nhận, hoặc
     *         rỗng nếu người dùng hủy
     */
    public Optional<BookingOutcome> getOutcome() {
        return Optional.ofNullable(outcome);
    }

    /**
     * Cung cấp kết quả đặt vé chi tiết theo từng ghế sau khi hộp thoại đóng.
     */
    public Map<String, BookingOutcome> getSeatOutcomes() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(seatOutcomes));
    }

    /**
     * Lấy họ tên hành khách người dùng đã nhập trên form để đồng bộ sang lịch sử
     * "Vé của tôi".
     */
    public String getPassengerName() {
        return (passengerNameField != null && passengerNameField.getText() != null)
                ? passengerNameField.getText().trim()
                : "";
    }
}
