package vn.nhom6.railway.client.viewmodel;

import javafx.application.Platform;
import javafx.beans.property.*;
import javafx.collections.FXCollections;
import javafx.collections.ObservableList;
import vn.nhom6.railway.client.ClientFactory;
import vn.nhom6.railway.client.network.GetRequestResultResponseDto;
import vn.nhom6.railway.client.network.JournalingBookingClient;
import vn.nhom6.railway.client.storage.PendingEntry;
import vn.nhom6.railway.client.storage.PendingState;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * ViewModel quản lý danh sách yêu cầu đang chờ xử lý và khôi phục sau restart (TASK TV1-D14).
 * <p>
 * Bất biến:
 * 1. Khởi động: nạp từ journal và hiển thị các mục PREPARED / SENT_UNRESOLVED là "CHƯA XÁC NHẬN" (UNKNOWN).
 * 2. Tuyệt đối không tự ý hiển thị thành công khi chưa nhận được phản hồi kết quả cuối.
 * 3. Chống bấm trùng khi đang busy.
 * 4. Không có import java.net hay java.sql (Clean Architecture).
 */
public class PendingRequestsViewModel {

    private final JournalingBookingClient journalingClient;
    private final ObservableList<PendingItem> pendingItems = FXCollections.observableArrayList();
    private final BooleanProperty busy = new SimpleBooleanProperty(false);
    private final StringProperty statusMessage = new SimpleStringProperty("Sẵn sàng theo dõi yêu cầu pending.");
    private java.util.function.Consumer<QueueResolutionNotice> onQueuedResolved;

    public record QueueResolutionNotice(
            String requestId,
            String commandType,
            Long queueNumber,
            String outcome,
            String ticketId,
            String reasonCode,
            String summaryText) {
        public boolean isConfirmed() {
            return "CONFIRMED".equalsIgnoreCase(outcome);
        }
    }

    public void setOnQueuedResolved(java.util.function.Consumer<QueueResolutionNotice> listener) {
        this.onQueuedResolved = listener;
    }

    public PendingRequestsViewModel(JournalingBookingClient journalingClient) {
        this.journalingClient = journalingClient;
        loadInitialSync();
    }

    private void loadInitialSync() {
        if (journalingClient == null || journalingClient.getJournal() == null) {
            return;
        }
        List<PendingEntry> entries = journalingClient.getJournal().loadPending();
        String srcLabel = determineSourceLabel();
        pendingItems.clear();
        for (PendingEntry entry : entries) {
            pendingItems.add(new PendingItem(entry, srcLabel));
        }
        if (entries.isEmpty()) {
            statusMessage.set("Không có yêu cầu nào đang chờ xử lý.");
        } else {
            statusMessage.set(String.format("Đã khôi phục %d yêu cầu chưa xác nhận từ journal.", entries.size()));
        }
    }

    private static void runOnFxThread(Runnable action) {
        try {
            if (Platform.isFxApplicationThread()) {
                action.run();
            } else {
                Platform.runLater(action);
            }
        } catch (IllegalStateException e) {
            // Hỗ trợ unit test không có JavaFX Application Toolkit
            action.run();
        }
    }

    /**
     * Nạp lại toàn bộ danh sách pending từ journal đĩa cục bộ.
     */
    public synchronized void reloadFromJournal() {
        if (journalingClient == null || journalingClient.getJournal() == null) {
            return;
        }

        List<PendingEntry> entries = journalingClient.getJournal().loadPending();
        runOnFxThread(() -> {
            pendingItems.clear();
            for (PendingEntry entry : entries) {
                pendingItems.add(new PendingItem(entry, determineSourceLabel()));
            }
            if (entries.isEmpty()) {
                statusMessage.set("Không có yêu cầu nào đang chờ xử lý.");
            } else {
                statusMessage.set(String.format("Đã khôi phục %d yêu cầu chưa xác nhận từ journal.", entries.size()));
            }
        });
    }

    /** Resume locally saved submissions, then reconcile durable receipts on the FX thread. */
    public void refreshQueuedResult() {
        if (journalingClient == null || busy.get()) return;
        var pending = journalingClient.getJournal().loadPending();
        var next = pending.stream().filter(e -> e.getState() == PendingState.AWAITING_QUEUE_RECEIPT).findFirst()
                .or(() -> pending.stream().filter(e -> e.getState() == PendingState.QUEUED).findFirst());
        next.ifPresent(entry -> {
            var item = pendingItems.stream().filter(row -> row.getRequestId().equals(entry.getRequestId()))
                    .findFirst().orElse(null);
            if (item == null) {
                item = new PendingItem(entry, determineSourceLabel());
                pendingItems.add(item);
            } else {
                item.syncFromEntry(entry);
            }
            if (entry.getState() == PendingState.AWAITING_QUEUE_RECEIPT) {
                retry(item);
            } else {
                checkResult(item);
            }
        });
    }

    private String determineSourceLabel() {
        if (vn.nhom6.railway.client.network.ClientConfig.isReleaseModeActive()) {
            return "REAL";
        }
        if (journalingClient == null) {
            return "DEV";
        }
        if (vn.nhom6.railway.client.network.DevSupportBridge.isDevMockClient(journalingClient)) {
            return "MOCK";
        }
        vn.nhom6.railway.client.network.BookingClient delegate = journalingClient.getDelegate();
        if (delegate instanceof vn.nhom6.railway.client.network.SocketBookingClient
                || delegate instanceof vn.nhom6.railway.client.network.LeaderAwareBookingClient) {
            return "REAL";
        }
        return "TEST";
    }

    /**
     * Kiểm tra kết quả (GET_REQUEST_RESULT) cho một mục pending cụ thể.
     */
    public CompletableFuture<GetRequestResultResponseDto> checkResult(PendingItem item) {
        Objects.requireNonNull(item, "item không được null");
        if (item.isChecking() || busy.get()) {
            return CompletableFuture.completedFuture(null);
        }

        item.setChecking(true);
        busy.set(true);
        statusMessage.set("Đang kiểm tra kết quả yêu cầu " + item.getRequestId() + "...");

        Long queueNumberBefore = journalingClient.getJournal().get(item.getRequestId())
                .map(PendingEntry::getQueueNumber).orElse(null);

        return journalingClient.getRequestResult(item.getRequestId()).whenComplete((response, throwable) -> {
            runOnFxThread(() -> {
                item.setChecking(false);
                busy.set(false);

                if (throwable != null) {
                    var pres = vn.nhom6.railway.client.controller.ErrorPresentationMapper.mapThrowable(throwable, false);
                    statusMessage.set("Chưa thể hoàn tất kiểm tra kết quả (" + pres.rawCode()
                            + "). Yêu cầu tiếp tục giữ trạng thái CHƯA XÁC NHẬN.");
                    return;
                }

                if (response != null) {
                    String state = response.getState();
                    if ("APPLIED_SUCCESS".equals(state)) {
                        item.updateResolved("CONFIRMED");
                        String summary = buildResolutionSummary(item, queueNumberBefore, "CONFIRMED",
                                response.getTicketId(), response.getReasonCode());
                        statusMessage.set(summary);
                        refreshViewsAfterResolution();
                        notifyQueuedResolution(item, queueNumberBefore, "CONFIRMED",
                                response.getTicketId(), response.getReasonCode(), summary);
                    } else if ("APPLIED_REJECTED".equals(state)) {
                        item.updateResolved("REJECTED");
                        String summary = buildResolutionSummary(item, queueNumberBefore, "REJECTED",
                                response.getTicketId(), response.getReasonCode());
                        statusMessage.set(summary);
                        refreshViewsAfterResolution();
                        notifyQueuedResolution(item, queueNumberBefore, "REJECTED",
                                response.getTicketId(), response.getReasonCode(), summary);
                    } else {
                        statusMessage.set("Yêu cầu " + item.getRequestId() + " chưa có kết quả (" + state + "), giữ CHƯA XÁC NHẬN.");
                    }
                }
            });
        });
    }

    private void refreshViewsAfterResolution() {
        vn.nhom6.railway.client.SeatsRefreshService srs = ClientFactory.getSeatsRefreshService();
        if (srs != null) {
            srs.refreshNow();
        }
        TicketLookupViewModel tlvm = ClientFactory.getTicketLookupViewModel();
        if (tlvm != null) {
            tlvm.loadConfirmedTicketsFromJournal();
        }
    }

    private void notifyQueuedResolution(PendingItem item, Long queueNumber, String outcome,
                                        String ticketId, String reasonCode, String summary) {
        if (queueNumber == null) {
            return;
        }
        var listener = onQueuedResolved;
        if (listener != null) {
            listener.accept(new QueueResolutionNotice(
                    item.getRequestId(),
                    item.getCommandType(),
                    queueNumber,
                    outcome,
                    ticketId,
                    reasonCode,
                    summary));
        }
    }

    private String buildResolutionSummary(PendingItem item, Long queueNumber, String outcome,
                                          String ticketId, String reasonCode) {
        String queueTag = queueNumber != null ? " (#" + queueNumber + ")" : "";
        boolean isCancel = "CANCEL_TICKET".equals(item.getCommandType());
        if ("CONFIRMED".equalsIgnoreCase(outcome)) {
            if (isCancel) {
                return "✓ Đã xác nhận HỦY VÉ" + queueTag
                        + (ticketId != null && !ticketId.isBlank() ? " · Mã vé: " + ticketId : "") + ".";
            }
            return "✓ Đã xác nhận ĐẶT VÉ" + queueTag
                    + (ticketId != null && !ticketId.isBlank() ? " · Mã vé: " + ticketId : "") + ".";
        }
        String reasonText = "SEAT_ALREADY_BOOKED".equals(reasonCode)
                ? "Ghế đã có người đặt trước"
                : ("TICKET_NOT_ACTIVE".equals(reasonCode)
                        ? "Vé không còn hiệu lực để hủy"
                        : (reasonCode != null && !reasonCode.isBlank() ? reasonCode : "Bị từ chối"));
        return "✗ Yêu cầu " + (isCancel ? "HỦY VÉ" : "ĐẶT VÉ") + queueTag + " bị từ chối: " + reasonText + ".";
    }

    /**
     * Gửi lại (retry) yêu cầu với cùng requestId và cùng payload nguyên văn.
     */
    public CompletableFuture<?> retry(PendingItem item) {
        Objects.requireNonNull(item, "item không được null");
        if (!item.isCanRetry() || busy.get()) {
            return CompletableFuture.completedFuture(null);
        }

        item.setChecking(true);
        busy.set(true);
        statusMessage.set("Đang gửi lại yêu cầu " + item.getRequestId() + "...");

        if ("CANCEL_TICKET".equals(item.getCommandType())) {
            return journalingClient.retryCancel(item.getRequestId()).whenComplete((response, throwable) -> {
                runOnFxThread(() -> {
                    item.setChecking(false);
                    busy.set(false);

                    if (throwable != null) {
                        var pres = vn.nhom6.railway.client.controller.ErrorPresentationMapper.mapThrowable(throwable, false);
                        statusMessage.set("Chưa nhận được phản hồi cuối khi gửi lại yêu cầu hủy (" + pres.rawCode()
                                + "). Yêu cầu tiếp tục giữ trạng thái CHƯA XÁC NHẬN.");
                        journalingClient.getJournal().get(item.getRequestId()).ifPresent(item::syncFromEntry);
                        return;
                    }

                    if (response != null) {
                        String outcome = response.getOutcome();
                        if ("CONFIRMED".equals(outcome)) {
                            item.updateResolved("CONFIRMED");
                            String summary = buildResolutionSummary(item, response.getQueueNumber(), "CONFIRMED",
                                    response.getTicketId(), response.getReasonCode());
                            statusMessage.set(summary);
                            refreshViewsAfterResolution();
                            notifyQueuedResolution(item, response.getQueueNumber(), "CONFIRMED",
                                    response.getTicketId(), response.getReasonCode(), summary);
                        } else if ("REJECTED".equals(outcome)) {
                            item.updateResolved("REJECTED");
                            String summary = buildResolutionSummary(item, response.getQueueNumber(), "REJECTED",
                                    response.getTicketId(), response.getReasonCode());
                            statusMessage.set(summary);
                            refreshViewsAfterResolution();
                            notifyQueuedResolution(item, response.getQueueNumber(), "REJECTED",
                                    response.getTicketId(), response.getReasonCode(), summary);
                        } else {
                            statusMessage.set(response.isQueued()
                                    ? "Đã xếp hàng hủy vé #" + response.getQueueNumber()
                                    : "Gửi lại hủy vé chưa nhận được kết quả cuối (" + outcome + "), tiếp tục giữ CHƯA XÁC NHẬN.");
                            journalingClient.getJournal().get(item.getRequestId()).ifPresent(item::syncFromEntry);
                        }
                    }
                });
            });
        }

        return journalingClient.retry(item.getRequestId()).whenComplete((response, throwable) -> {
            runOnFxThread(() -> {
                item.setChecking(false);
                busy.set(false);

                if (throwable != null) {
                    var pres = vn.nhom6.railway.client.controller.ErrorPresentationMapper.mapThrowable(throwable, false);
                    statusMessage.set("Chưa nhận được phản hồi cuối khi gửi lại yêu cầu đặt vé (" + pres.rawCode()
                            + "). Yêu cầu tiếp tục giữ trạng thái CHƯA XÁC NHẬN.");
                    // Cập nhật số lần thử từ journal
                    journalingClient.getJournal().get(item.getRequestId()).ifPresent(item::syncFromEntry);
                    return;
                }

                if (response != null) {
                    String outcome = response.getOutcome();
                    if ("CONFIRMED".equals(outcome)) {
                        item.updateResolved("CONFIRMED");
                        String summary = buildResolutionSummary(item, response.getQueueNumber(), "CONFIRMED",
                                response.getTicketId(), response.getReasonCode());
                        statusMessage.set(summary);
                        refreshViewsAfterResolution();
                        notifyQueuedResolution(item, response.getQueueNumber(), "CONFIRMED",
                                response.getTicketId(), response.getReasonCode(), summary);
                    } else if ("REJECTED".equals(outcome)) {
                        item.updateResolved("REJECTED");
                        String summary = buildResolutionSummary(item, response.getQueueNumber(), "REJECTED",
                                response.getTicketId(), response.getReasonCode());
                        statusMessage.set(summary);
                        refreshViewsAfterResolution();
                        notifyQueuedResolution(item, response.getQueueNumber(), "REJECTED",
                                response.getTicketId(), response.getReasonCode(), summary);
                    } else {
                        statusMessage.set(response.isQueued() ? "Đã xếp hàng #" + response.getQueueNumber()
                                : "Chưa có kết quả cuối (" + outcome + ").");
                        journalingClient.getJournal().get(item.getRequestId()).ifPresent(item::syncFromEntry);
                    }
                }
            });
        });
    }

    public ObservableList<PendingItem> getPendingItems() {
        return pendingItems;
    }

    public BooleanProperty busyProperty() {
        return busy;
    }

    public boolean isBusy() {
        return busy.get();
    }

    public StringProperty statusMessageProperty() {
        return statusMessage;
    }

    public String getStatusMessage() {
        return statusMessage.get();
    }

    // =========================================================================
    // MODEL DỮ LIỆU HIỂN THỊ TRÊN UI (PENDING ITEM)
    // =========================================================================

    public static class PendingItem {
        private final String requestId;
        private final String commandType;
        private final String summary;
        private final String sourceLabel;

        private final ObjectProperty<PendingState> state = new SimpleObjectProperty<>();
        private final StringProperty displayStatus = new SimpleStringProperty();
        private final StringProperty styleClass = new SimpleStringProperty();
        private final IntegerProperty attemptCount = new SimpleIntegerProperty();
        private final StringProperty lastAttempt = new SimpleStringProperty();
        private final BooleanProperty checking = new SimpleBooleanProperty(false);
        private final BooleanProperty canRetry = new SimpleBooleanProperty(false);

        public PendingItem(PendingEntry entry, String sourceLabel) {
            this.requestId = entry.getRequestId();
            this.commandType = entry.getCommandType();
            this.summary = entry.getSummary();
            this.sourceLabel = sourceLabel;
            syncFromEntry(entry);
        }

        public void syncFromEntry(PendingEntry entry) {
            this.state.set(entry.getState());
            this.attemptCount.set(entry.getAttemptCount());
            this.lastAttempt.set(entry.getLastAttemptAtString() != null ? entry.getLastAttemptAtString() : entry.getCreatedAtString());

            PendingState s = entry.getState();
            if (s == PendingState.QUEUED) {
                displayStatus.set("ĐÃ XẾP HÀNG #" + entry.getQueueNumber());
                styleClass.set("booking-status-unknown");
                canRetry.set(false);
            } else if (s == PendingState.AWAITING_QUEUE_RECEIPT) {
                displayStatus.set("CHỜ NHẬN SỐ THỨ TỰ");
                styleClass.set("booking-status-unknown");
                canRetry.set(true);
            } else if (s == PendingState.PREPARED || s == PendingState.SENT_UNRESOLVED) {
                this.displayStatus.set("CHƯA XÁC NHẬN");
                this.styleClass.set("booking-status-unknown");
                this.canRetry.set(true);
            } else if (s == PendingState.RESOLVED) {
                String outcome = entry.getFinalOutcome();
                if ("CONFIRMED".equals(outcome)) {
                    this.displayStatus.set("ĐÃ XÁC NHẬN");
                    this.styleClass.set("booking-status-confirmed");
                } else {
                    this.displayStatus.set("BỊ TỪ CHỐI");
                    this.styleClass.set("booking-status-rejected");
                }
                this.canRetry.set(false);
            } else if (s == PendingState.CORRUPT) {
                this.displayStatus.set("DỮ LIỆU HƯ HỎNG");
                this.styleClass.set("status-error");
                this.canRetry.set(false); // Khóa nút gửi lại khi corrupt
            } else {
                this.displayStatus.set("CHƯA GỬI");
                this.styleClass.set("status-error");
                this.canRetry.set(true);
            }
        }

        public void updateResolved(String outcome) {
            this.state.set(PendingState.RESOLVED);
            if ("CONFIRMED".equals(outcome)) {
                this.displayStatus.set("ĐÃ XÁC NHẬN");
                this.styleClass.set("booking-status-confirmed");
            } else {
                this.displayStatus.set("BỊ TỪ CHỐI");
                this.styleClass.set("booking-status-rejected");
            }
            this.canRetry.set(false);
        }

        public String getRequestId() {
            return requestId;
        }

        public String getCommandType() {
            return commandType;
        }

        public String getSummary() {
            return summary;
        }

        public String getSourceLabel() {
            return sourceLabel;
        }

        public PendingState getState() {
            return state.get();
        }

        public ObjectProperty<PendingState> stateProperty() {
            return state;
        }

        public String getDisplayStatus() {
            return displayStatus.get();
        }

        public StringProperty displayStatusProperty() {
            return displayStatus;
        }

        public String getStyleClass() {
            return styleClass.get();
        }

        public StringProperty styleClassProperty() {
            return styleClass;
        }

        public int getAttemptCount() {
            return attemptCount.get();
        }

        public IntegerProperty attemptCountProperty() {
            return attemptCount;
        }

        public String getLastAttempt() {
            return lastAttempt.get();
        }

        public StringProperty lastAttemptProperty() {
            return lastAttempt;
        }

        public boolean isChecking() {
            return checking.get();
        }

        public BooleanProperty checkingProperty() {
            return checking;
        }

        public void setChecking(boolean checking) {
            this.checking.set(checking);
        }

        public boolean isCanRetry() {
            return canRetry.get();
        }

        public BooleanProperty canRetryProperty() {
            return canRetry;
        }
    }
}
