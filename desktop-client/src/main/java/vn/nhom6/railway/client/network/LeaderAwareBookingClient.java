package vn.nhom6.railway.client.network;

import vn.nhom6.railway.client.network.ClusterStatusClient.DataSource;
import vn.nhom6.railway.client.viewmodel.ClusterConnectionViewModel;
import vn.nhom6.railway.protocol.dto.BookTicketRequestDto;
import vn.nhom6.railway.protocol.dto.GetSeatsRequestDto;
import vn.nhom6.railway.protocol.dto.LocalSeatsResponseDto;

import java.io.IOException;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Decorator của {@link BookingClient} có khả năng tự động chuyển hướng theo {@code leaderHint} (TASK TV1-D12).
 * <p>
 * Nguyên tắc an toàn phân tán bắt buộc (AGENTS.md & SPEC-03):
 * <ul>
 *   <li><b>Giữ nguyên {@code requestId}:</b> requestId do UI/ViewModel truyền vào là bất biến suốt toàn bộ
 *       chu kỳ retry/redirect. Client TUYỆT ĐỐI KHÔNG sinh requestId mới.</li>
 *   <li><b>MessageId mới mỗi frame:</b> Mỗi lần gửi gói tin qua socket tới node mới đều sinh envelope có messageId mới.</li>
 *   <li><b>Redirect KHÔNG PHẢI là CONFIRMED:</b> Kết quả CONFIRMED chỉ được trả về khi Node Leader thật sự trả về CONFIRMED.
 *       Mọi bước redirect hay hint không bao giờ được tự ý suy đoán thành CONFIRMED.</li>
 *   <li><b>Xác thực leaderHint nghiêm ngặt:</b> Chỉ tin và kết nối tới nodeId nằm trong danh bạ cấu hình {@link ClusterEndpoints};
 *       từ chối hint rỗng, hint trỏ vào chính node từ chối, hoặc vòng lặp (A -> B -> A).</li>
 *   <li><b>Giới hạn chuyển hướng:</b> Tuân thủ {@link RedirectPolicy#maxRedirects()} và {@link RedirectPolicy#totalTimeoutMs()}.
 *       Dừng và trả mã lỗi rõ ràng {@code NOT_LEADER_UNRESOLVED} khi hết lượt hoặc không giải quyết được.</li>
 *   <li><b>Phân biệt trạng thái:</b> Lỗi trước khi gửi = {@code CONNECTION_FAILED}; timeout/mất kết nối sau khi gửi = {@code UNKNOWN}
 *       (không biến thành {@code REJECTED}); {@code NO_QUORUM} và {@code REQUEST_ID_CONFLICT} giữ nguyên không redirect.</li>
 *   <li><b>Ghi nhớ Leader:</b> Lưu {@code knownLeaderId} để các lệnh tiếp theo gửi thẳng tới Leader; xóa khi Leader đó offline hoặc từ chối.</li>
 *   <li><b>Bất đồng bộ:</b> Chạy hoàn toàn trên daemon thread pool, trả {@link CompletableFuture}, không chặn JavaFX thread.</li>
 * </ul>
 */
public class LeaderAwareBookingClient implements BookingClient, AutoCloseable {

    private static final System.Logger LOGGER = System.getLogger(LeaderAwareBookingClient.class.getName());

    public static final String ERROR_NOT_LEADER_UNRESOLVED = "NOT_LEADER_UNRESOLVED";
    public static final String ERROR_CONNECTION_FAILED = "CONNECTION_FAILED";

    private final ClusterEndpoints clusterEndpoints;
    private final Function<NodeEndpoint, BookingClient> clientFactory;
    private final RedirectPolicy redirectPolicy;
    private final ClusterConnectionViewModel connectionViewModel;
    private final ClusterNodeSelector nodeSelector;
    private final ExecutorService executor;

    private final AtomicReference<String> knownLeaderId = new AtomicReference<>(null);
    private final Map<String, BookingClient> clientCache = new ConcurrentHashMap<>();
    private final List<LeaderStateListener> leaderStateListeners = new CopyOnWriteArrayList<>();

    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger(1);
    private static final ThreadFactory DAEMON_THREAD_FACTORY = r -> {
        Thread t = new Thread(r, "leader-aware-client-worker-" + THREAD_COUNTER.getAndIncrement());
        t.setDaemon(true);
        return t;
    };

    public LeaderAwareBookingClient(
            ClusterEndpoints clusterEndpoints,
            Function<NodeEndpoint, BookingClient> clientFactory,
            RedirectPolicy redirectPolicy,
            ClusterConnectionViewModel connectionViewModel,
            String initialNodeId,
            ClusterNodeSelector nodeSelector) {
        this.clusterEndpoints = Objects.requireNonNull(clusterEndpoints, "clusterEndpoints không được null");
        this.clientFactory = (clientFactory != null) ? clientFactory : this::createDefaultSocketClient;
        this.redirectPolicy = (redirectPolicy != null) ? redirectPolicy : RedirectPolicy.defaultPolicy();
        this.connectionViewModel = connectionViewModel;
        this.nodeSelector = nodeSelector;
        this.executor = Executors.newCachedThreadPool(DAEMON_THREAD_FACTORY);

        if (initialNodeId != null && !initialNodeId.isBlank() && this.clusterEndpoints.containsNode(initialNodeId)) {
            this.knownLeaderId.set(initialNodeId.trim());
        }
    }

    public LeaderAwareBookingClient(
            ClusterEndpoints clusterEndpoints,
            Function<NodeEndpoint, BookingClient> clientFactory,
            RedirectPolicy redirectPolicy,
            ClusterConnectionViewModel connectionViewModel,
            String initialNodeId) {
        this(clusterEndpoints, clientFactory, redirectPolicy, connectionViewModel, initialNodeId, null);
    }

    public LeaderAwareBookingClient(
            ClusterEndpoints clusterEndpoints,
            ClusterConnectionViewModel connectionViewModel,
            ClusterNodeSelector nodeSelector) {
        this(clusterEndpoints, null, RedirectPolicy.defaultPolicy(), connectionViewModel, null, nodeSelector);
    }

    public LeaderAwareBookingClient(ClusterEndpoints clusterEndpoints) {
        this(clusterEndpoints, null, RedirectPolicy.defaultPolicy(), null, null);
    }

    public LeaderAwareBookingClient(ClusterEndpoints clusterEndpoints, ClusterConnectionViewModel connectionViewModel) {
        this(clusterEndpoints, null, RedirectPolicy.defaultPolicy(), connectionViewModel, null);
    }

    public LeaderAwareBookingClient(ClusterEndpoints clusterEndpoints, Function<NodeEndpoint, BookingClient> clientFactory) {
        this(clusterEndpoints, clientFactory, RedirectPolicy.defaultPolicy(), null, null);
    }

    private BookingClient createDefaultSocketClient(NodeEndpoint endpoint) {
        int timeoutMs = (int) redirectPolicy.stepTimeoutMs();
        return new SocketBookingClient(endpoint.host(), endpoint.port(), timeoutMs, timeoutMs, "client-desktop");
    }

    public String getKnownLeaderId() {
        return knownLeaderId.get();
    }

    public void setKnownLeaderId(String leaderId) {
        if (leaderId != null && clusterEndpoints.containsNode(leaderId)) {
            String trimmed = leaderId.trim();
            knownLeaderId.set(trimmed);
            notifyLeaderDiscovered(trimmed, DataSource.REAL);
        } else {
            knownLeaderId.set(null);
        }
    }

    public void resetKnownLeader() {
        knownLeaderId.set(null);
    }

    /**
     * Tìm node khả dụng kế tiếp chưa thử qua để tự động failover khi node hiện tại
     * bị lỗi kết nối hoặc timeout (giữ nguyên requestId cho Idempotency).
     */
    private String findNextFailoverNode(Set<String> visitedNodes) {
        if (nodeSelector != null) {
            try {
                NodeEndpoint sel = nodeSelector.selectNode();
                if (sel != null && sel.nodeId() != null && !visitedNodes.contains(sel.nodeId())
                        && clusterEndpoints.containsNode(sel.nodeId())) {
                    return sel.nodeId();
                }
            } catch (Exception ignored) {
            }
        }
        for (String id : clusterEndpoints.getAllNodeIds()) {
            if (!visitedNodes.contains(id)) {
                return id;
            }
        }
        return null;
    }

    // =========================================================================
    // QUẢN LÝ LEADER STATE LISTENERS & FAILOVER DISCOVERY (TASK TV1-D21)
    // =========================================================================

    public void addLeaderStateListener(LeaderStateListener listener) {
        if (listener != null && !leaderStateListeners.contains(listener)) {
            leaderStateListeners.add(listener);
        }
    }

    public void removeLeaderStateListener(LeaderStateListener listener) {
        leaderStateListeners.remove(listener);
    }

    public List<LeaderStateListener> getLeaderStateListeners() {
        return List.copyOf(leaderStateListeners);
    }

    public void notifyLeaderLost(String oldLeaderId, String reason) {
        for (LeaderStateListener l : leaderStateListeners) {
            try {
                l.onLeaderLost(oldLeaderId, reason);
            } catch (Exception ignored) {
            }
        }
    }

    public void notifySearchingLeader() {
        for (LeaderStateListener l : leaderStateListeners) {
            try {
                l.onSearchingLeader();
            } catch (Exception ignored) {
            }
        }
    }

    public void notifyLeaderDiscovered(String newLeaderId, DataSource source) {
        for (LeaderStateListener l : leaderStateListeners) {
            try {
                l.onLeaderDiscovered(newLeaderId, source);
            } catch (Exception ignored) {
            }
        }
    }

    public void notifyNoLeaderAvailable() {
        for (LeaderStateListener l : leaderStateListeners) {
            try {
                l.onNoLeaderAvailable();
            } catch (Exception ignored) {
            }
        }
    }

    /**
     * Dò tìm Leader khả dụng trong cụm bằng GET_SEATS (thao tác đọc theo SPEC-03).
     * TUYỆT ĐỐI không gửi lệnh BOOK hay CANCEL để dò đường.
     */
    public CompletableFuture<String> discoverLeader() {
        return CompletableFuture.supplyAsync(() -> {
            notifySearchingLeader();
            int maxRounds = 3;
            long backoffMs = 150;
            for (int round = 1; round <= maxRounds; round++) {
                for (NodeEndpoint ep : clusterEndpoints.getAllEndpoints()) {
                    String nodeId = ep.nodeId();
                    try {
                        BookingClient client = getOrCreateClient(nodeId);
                        GetSeatsResponseDto res = client.getSeats(new GetSeatsRequestDto("SE-001"))
                                .get(redirectPolicy.stepTimeoutMs(), TimeUnit.MILLISECONDS);
                        if (res != null) {
                            String discoveredLeader = (res.getLeaderId() != null && clusterEndpoints.containsNode(res.getLeaderId()))
                                    ? res.getLeaderId()
                                    : nodeId;
                            knownLeaderId.set(discoveredLeader);
                            if (connectionViewModel != null) {
                                connectionViewModel.applyLeaderHint(discoveredLeader, DataSource.REAL);
                            }
                            notifyLeaderDiscovered(discoveredLeader, DataSource.REAL);
                            return discoveredLeader;
                        }
                    } catch (ExecutionException e) {
                        Throwable cause = e.getCause() != null ? e.getCause() : e;
                        if (cause instanceof NotLeaderException nle) {
                            String hint = nle.getLeaderHint();
                            if (hint != null && clusterEndpoints.containsNode(hint)) {
                                knownLeaderId.set(hint);
                                if (connectionViewModel != null) {
                                    connectionViewModel.applyLeaderHint(hint, DataSource.REAL);
                                }
                                notifyLeaderDiscovered(hint, DataSource.REAL);
                                return hint;
                            }
                        }
                    } catch (Exception ignored) {
                    }
                }
                try {
                    Thread.sleep(backoffMs);
                    backoffMs = Math.min(1000, backoffMs * 2);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            notifyNoLeaderAvailable();
            return null;
        }, executor);
    }

    public ClusterEndpoints getClusterEndpoints() {
        return clusterEndpoints;
    }

    public ClusterNodeSelector getNodeSelector() {
        return nodeSelector;
    }

    public RedirectPolicy getRedirectPolicy() {
        return redirectPolicy;
    }

    private BookingClient getOrCreateClient(String nodeId) {
        NodeEndpoint ep = clusterEndpoints.getEndpoint(nodeId);
        if (ep == null) {
            throw new IllegalArgumentException("Không tìm thấy endpoint cho nodeId: " + nodeId);
        }
        return clientCache.computeIfAbsent(nodeId, id -> clientFactory.apply(ep));
    }

    // =========================================================================
    // BOOK_TICKET CÓ CHUYỂN HƯỚNG LEADER
    // =========================================================================

    @Override
    public CompletableFuture<BookTicketResponseDto> book(BookTicketRequestDto request) {
        if (request == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("request không được null"));
        }
        String requestId = request.getRequestId();
        if (requestId == null || requestId.isBlank()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("requestId không được null hoặc rỗng"));
        }

        return CompletableFuture.supplyAsync(() -> executeBookWithRedirect(request), executor);
    }

    private static boolean isStaleSocketEof(Throwable throwable) {
        Throwable cur = throwable;
        while (cur != null) {
            String msg = cur.getMessage();
            if (cur instanceof java.io.EOFException
                    || (msg != null && (msg.contains("clean EOF") || msg.contains("Connection closed by peer")))) {
                return true;
            }
            if (cur.getCause() == cur) {
                break;
            }
            cur = cur.getCause();
        }
        return false;
    }

    private BookTicketResponseDto executeBookWithRedirect(BookTicketRequestDto request) {
        long startTime = System.currentTimeMillis();
        Set<String> staleRetriedNodes = new java.util.HashSet<>();
        String requestId = request.getRequestId();
        Set<String> visitedNodes = new LinkedHashSet<>();
        int redirectCount = 0;

        String targetNodeId = knownLeaderId.get();
        if (targetNodeId == null || !clusterEndpoints.containsNode(targetNodeId)) {
            if (nodeSelector != null) {
                try {
                    NodeEndpoint sel = nodeSelector.selectNode();
                    targetNodeId = sel.nodeId();
                } catch (Exception e) {
                    targetNodeId = clusterEndpoints.getDefaultNodeId();
                }
            } else {
                targetNodeId = clusterEndpoints.getDefaultNodeId();
            }
        }

        while (true) {
            long elapsed = System.currentTimeMillis() - startTime;
            if (elapsed >= redirectPolicy.totalTimeoutMs()) {
                logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "TOTAL_TIMEOUT_EXCEEDED", "TIMEOUT_UNKNOWN");
                return new BookTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        null,
                        request.getTripId(),
                        request.getSeatId(),
                        "TIMEOUT_UNKNOWN",
                        null,
                        false,
                        null,
                        "Hết thời gian chờ tổng thể (" + redirectPolicy.totalTimeoutMs() + "ms) khi thực hiện chuyển hướng"
                );
            }

            if (targetNodeId == null || !clusterEndpoints.containsNode(targetNodeId)) {
                logStep(requestId, "N/A", "BOOK_TICKET", "UNKNOWN", targetNodeId, redirectCount,
                        "TARGET_NODE_NOT_IN_CONFIG", ERROR_NOT_LEADER_UNRESOLVED);
                return new BookTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        null,
                        request.getTripId(),
                        request.getSeatId(),
                        ERROR_NOT_LEADER_UNRESOLVED,
                        null,
                        false,
                        targetNodeId,
                        "Node đích không có trong danh bạ cấu hình: " + targetNodeId
                );
            }

            if (visitedNodes.contains(targetNodeId)) {
                logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "LOOP_DETECTED", ERROR_NOT_LEADER_UNRESOLVED);
                return new BookTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        null,
                        request.getTripId(),
                        request.getSeatId(),
                        ERROR_NOT_LEADER_UNRESOLVED,
                        null,
                        false,
                        targetNodeId,
                        "Phát hiện vòng lặp chuyển hướng: " + visitedNodes + " -> " + targetNodeId
                );
            }

            visitedNodes.add(targetNodeId);
            NodeEndpoint ep = clusterEndpoints.getEndpoint(targetNodeId);

            if (connectionViewModel != null) {
                connectionViewModel.updateConnectedNode(targetNodeId, ep.toAddressString());
            }

            BookingClient client;
            try {
                client = getOrCreateClient(targetNodeId);
            } catch (Exception e) {
                if (nodeSelector != null) {
                    nodeSelector.markFailed(targetNodeId);
                }
                if (targetNodeId.equals(knownLeaderId.get())) {
                    resetKnownLeader();
                }
                logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "CLIENT_INIT_FAILED: " + e.getMessage(), ERROR_CONNECTION_FAILED);
                return new BookTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        null,
                        request.getTripId(),
                        request.getSeatId(),
                        ERROR_CONNECTION_FAILED,
                        null,
                        false,
                        null,
                        "Không thể khởi tạo kết nối tới " + targetNodeId + ": " + e.getMessage()
                );
            }

            long remainingTotal = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
            long stepTimeout = Math.min(redirectPolicy.stepTimeoutMs(), Math.max(100, remainingTotal));

            BookTicketResponseDto response;
            try {
                // Gửi nguyên request với cùng requestId và cùng payload
                response = client.book(request).get(stepTimeout, TimeUnit.MILLISECONDS);
                if (nodeSelector != null) {
                    nodeSelector.markSuccess(targetNodeId);
                }
            } catch (TimeoutException e) {
                if (nodeSelector != null) {
                    nodeSelector.markFailed(targetNodeId);
                }
                if (targetNodeId.equals(knownLeaderId.get())) {
                    resetKnownLeader();
                    notifyLeaderLost(targetNodeId, "Timeout phản hồi từ Leader (" + redirectPolicy.stepTimeoutMs() + "ms)");
                    notifySearchingLeader();
                }
                long totalElapsed = System.currentTimeMillis() - startTime;
                long remainingAfter = redirectPolicy.totalTimeoutMs() - totalElapsed;
                String nextNode = remainingAfter > 300 ? findNextFailoverNode(visitedNodes) : null;
                if (nextNode != null) {
                    logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, nextNode, redirectCount,
                            "STEP_TIMEOUT_FAILOVER", "RETRY_NEXT_NODE");
                    targetNodeId = nextNode;
                    continue;
                }
                boolean isTotalTimeout = totalElapsed >= redirectPolicy.totalTimeoutMs() || remainingTotal <= stepTimeout;
                String msg = isTotalTimeout
                        ? "Hết thời gian chờ tổng thể của lệnh đặt vé (" + redirectPolicy.totalTimeoutMs() + "ms)"
                        : "Hết thời gian chờ phản hồi từ Node " + targetNodeId + " (" + redirectPolicy.stepTimeoutMs() + "ms)";
                logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                        isTotalTimeout ? "TOTAL_TIMEOUT_EXCEEDED" : "STEP_TIMEOUT", "TIMEOUT_UNKNOWN");
                return new BookTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        null,
                        request.getTripId(),
                        request.getSeatId(),
                        "TIMEOUT_UNKNOWN",
                        null,
                        false,
                        null,
                        msg
                );
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                long remainingAfter = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
                if (isStaleSocketEof(cause) && remainingAfter > 300 && staleRetriedNodes.add(targetNodeId)) {
                    // Socket keep-alive bị server đóng sau 15s idle (clean EOF) -> mở socket mới thử lại đúng node này 1 lần
                    visitedNodes.remove(targetNodeId);
                    logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                            "STALE_SOCKET_EOF_RETRY", "RETRY_SAME_NODE");
                    continue;
                }
                if (nodeSelector != null) {
                    nodeSelector.markFailed(targetNodeId);
                }
                if (targetNodeId.equals(knownLeaderId.get())) {
                    resetKnownLeader();
                    notifyLeaderLost(targetNodeId, "Lỗi kết nối socket: " + cause.getMessage());
                    notifySearchingLeader();
                }
                String nextNode = remainingAfter > 300 ? findNextFailoverNode(visitedNodes) : null;
                if (nextNode != null) {
                    logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, nextNode, redirectCount,
                            "CONNECTION_ERROR_FAILOVER: " + cause.getMessage(), "RETRY_NEXT_NODE");
                    targetNodeId = nextNode;
                    continue;
                }
                logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "CONNECTION_ERROR: " + cause.getMessage(), ERROR_CONNECTION_FAILED);
                return new BookTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        null,
                        request.getTripId(),
                        request.getSeatId(),
                        ERROR_CONNECTION_FAILED,
                        null,
                        false,
                        null,
                        "Lỗi kết nối tới Node " + targetNodeId + ": " + cause.getMessage()
                );
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "INTERRUPTED", "UNKNOWN");
                return new BookTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        null,
                        request.getTripId(),
                        request.getSeatId(),
                        "INTERRUPTED",
                        null,
                        false,
                        null,
                        "Thao tác bị gián đoạn"
                );
            }

            // Phân tích kết quả nhận được
            // Any node can acknowledge admission or relay an already applied queue result.
            if (response.getQueueNumber() != null) return response;
            if (response.isConfirmed()) {
                knownLeaderId.set(targetNodeId);
                notifyLeaderDiscovered(targetNodeId, DataSource.REAL);
                if (connectionViewModel != null) {
                    connectionViewModel.applyLeaderHint(targetNodeId, ClusterStatusClient.DataSource.REAL);
                }
                logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "CONFIRMED_BY_LEADER", "CONFIRMED");
                return response;
            }

            String reasonCode = response.getReasonCode();

            // Các trường hợp KHÔNG ĐƯỢC REDIRECT:
            // 1. REJECTED nghiệp vụ (ví dụ SEAT_ALREADY_BOOKED)
            // 2. REQUEST_ID_CONFLICT (xung đột payload cùng requestId)
            // 3. NO_QUORUM (cụm mất đa số voter, không redirect)
            if (response.isRejected()
                    || "REQUEST_ID_CONFLICT".equalsIgnoreCase(reasonCode)
                    || "NO_QUORUM".equalsIgnoreCase(reasonCode)) {
                logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "TERMINAL_STATUS: " + reasonCode, response.getOutcome());
                return response;
            }

            // Trường hợp NOT_LEADER: tiến hành kiểm tra leaderHint để redirect
            if ("NOT_LEADER".equalsIgnoreCase(reasonCode)) {
                String hint = response.getLeaderHint();

                if (hint == null || hint.isBlank()) {
                    if (targetNodeId.equals(knownLeaderId.get())) {
                        resetKnownLeader();
                        notifyLeaderLost(targetNodeId, "Node trả NOT_LEADER với hint rỗng");
                    }
                    notifySearchingLeader();
                    logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, "NONE", redirectCount,
                            "NOT_LEADER_HINT_NULL", ERROR_NOT_LEADER_UNRESOLVED);
                    return new BookTicketResponseDto(
                            requestId,
                            "UNKNOWN",
                            null,
                            request.getTripId(),
                            request.getSeatId(),
                            ERROR_NOT_LEADER_UNRESOLVED,
                            null,
                            false,
                            null,
                            "Node " + targetNodeId + " trả NOT_LEADER nhưng không kèm leaderHint"
                    );
                }

                hint = hint.trim();

                // Kiểm tra 1: hint phải thuộc danh bạ cấu hình
                if (!clusterEndpoints.containsNode(hint)) {
                    logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, hint, redirectCount,
                            "UNTRUSTED_LEADER_HINT: " + hint, ERROR_NOT_LEADER_UNRESOLVED);
                    return new BookTicketResponseDto(
                            requestId,
                            "UNKNOWN",
                            null,
                            request.getTripId(),
                            request.getSeatId(),
                            ERROR_NOT_LEADER_UNRESOLVED,
                            null,
                            false,
                            hint,
                            "Gợi ý leaderHint không nằm trong cấu hình cụm đã nạp: " + hint
                    );
                }

                // Kiểm tra 2: hint không được trùng chính node vừa từ chối
                if (hint.equals(targetNodeId)) {
                    logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, hint, redirectCount,
                            "SELF_REFERENCING_HINT", ERROR_NOT_LEADER_UNRESOLVED);
                    return new BookTicketResponseDto(
                            requestId,
                            "UNKNOWN",
                            null,
                            request.getTripId(),
                            request.getSeatId(),
                            ERROR_NOT_LEADER_UNRESOLVED,
                            null,
                            false,
                            hint,
                            "Gợi ý leaderHint trùng chính Node vừa từ chối: " + hint
                    );
                }

                // Kiểm tra 3: hint không được nằm trong tập node đã ghé (chống vòng A -> B -> A)
                if (visitedNodes.contains(hint)) {
                    logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, hint, redirectCount,
                            "LOOP_DETECTED_ON_HINT", ERROR_NOT_LEADER_UNRESOLVED);
                    return new BookTicketResponseDto(
                            requestId,
                            "UNKNOWN",
                            null,
                            request.getTripId(),
                            request.getSeatId(),
                            ERROR_NOT_LEADER_UNRESOLVED,
                            null,
                            false,
                            hint,
                            "Phát hiện vòng lặp chuyển hướng: " + visitedNodes + " -> " + hint
                    );
                }

                // Kiểm tra 4: không vượt quá số lần redirect tối đa
                if (redirectCount >= redirectPolicy.maxRedirects()) {
                    logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, hint, redirectCount,
                            "MAX_REDIRECTS_EXCEEDED (" + redirectPolicy.maxRedirects() + ")", ERROR_NOT_LEADER_UNRESOLVED);
                    return new BookTicketResponseDto(
                            requestId,
                            "UNKNOWN",
                            null,
                            request.getTripId(),
                            request.getSeatId(),
                            ERROR_NOT_LEADER_UNRESOLVED,
                            null,
                            false,
                            hint,
                            "Vượt quá số lần chuyển hướng tối đa (" + redirectPolicy.maxRedirects() + ")"
                    );
                }

                // Hint hợp lệ -> chuẩn bị redirect sang Node tiếp theo
                redirectCount++;
                String fromNode = targetNodeId;
                targetNodeId = hint;
                knownLeaderId.set(hint);
                notifyLeaderDiscovered(hint, DataSource.REAL);

                if (connectionViewModel != null) {
                    connectionViewModel.applyLeaderHint(hint, ClusterStatusClient.DataSource.REAL);
                }

                logStep(requestId, "N/A", "BOOK_TICKET", fromNode, targetNodeId, redirectCount,
                        "REDIRECTING_TO_HINT", "REDIRECT");
                continue;
            }

            // Trường hợp các lỗi khác hoặc TIMEOUT_UNKNOWN từ server
            logStep(requestId, "N/A", "BOOK_TICKET", targetNodeId, targetNodeId, redirectCount,
                    "OTHER_RESPONSE: " + reasonCode, response.getOutcome());
            return response;
        }
    }

    // =========================================================================
    // GET_SEATS CÓ CHUYỂN HƯỚNG LEADER
    // =========================================================================

    @Override
    public CompletableFuture<GetSeatsResponseDto> getSeats(GetSeatsRequestDto request) {
        if (request == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("request không được null"));
        }
        return CompletableFuture.supplyAsync(() -> executeGetSeatsWithRedirect(request), executor);
    }

    @Override
    public CompletableFuture<LocalSeatsResponseDto> getLocalSeats(GetSeatsRequestDto request) {
        return CompletableFuture.supplyAsync(() -> {
            Set<String> tried = new LinkedHashSet<>();
            String nodeId = findNextFailoverNode(tried);
            Exception lastFailure = null;
            while (nodeId != null) {
                tried.add(nodeId);
                try {
                    var replica = getOrCreateClient(nodeId).getLocalSeats(request)
                            .get(redirectPolicy.stepTimeoutMs(), TimeUnit.MILLISECONDS);
                    if (nodeId.equals(replica.nodeId())) {
                        return replica;
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new CompletionException(ex);
                } catch (ExecutionException | TimeoutException ex) {
                    lastFailure = ex;
                }
                nodeId = findNextFailoverNode(tried);
            }
            throw new CompletionException(new IOException("No readable seat replica", lastFailure));
        }, executor);
    }

    private GetSeatsResponseDto executeGetSeatsWithRedirect(GetSeatsRequestDto request) {
        long startTime = System.currentTimeMillis();
        Set<String> staleRetriedNodes = new HashSet<>();
        Set<String> visitedNodes = new LinkedHashSet<>();
        int redirectCount = 0;

        String targetNodeId = knownLeaderId.get();
        if (targetNodeId == null || !clusterEndpoints.containsNode(targetNodeId)) {
            if (nodeSelector != null) {
                try {
                    NodeEndpoint sel = nodeSelector.selectNode();
                    targetNodeId = sel.nodeId();
                } catch (Exception e) {
                    targetNodeId = clusterEndpoints.getDefaultNodeId();
                }
            } else {
                targetNodeId = clusterEndpoints.getDefaultNodeId();
            }
        }

        while (true) {
            long elapsed = System.currentTimeMillis() - startTime;
            if (elapsed >= redirectPolicy.totalTimeoutMs()) {
                throw new CompletionException(new TimeoutException("Hết thời gian chờ tổng thể khi lấy sơ đồ ghế"));
            }

            if (targetNodeId == null || !clusterEndpoints.containsNode(targetNodeId) || visitedNodes.contains(targetNodeId)) {
                throw new CompletionException(new IOException("Không thể chuyển hướng GET_SEATS: node không hợp lệ hoặc lặp: " + targetNodeId));
            }

            visitedNodes.add(targetNodeId);
            NodeEndpoint ep = clusterEndpoints.getEndpoint(targetNodeId);

            if (connectionViewModel != null) {
                connectionViewModel.updateConnectedNode(targetNodeId, ep.toAddressString());
            }

            BookingClient client = getOrCreateClient(targetNodeId);

            try {
                long stepTimeout = redirectPolicy.stepTimeoutMs();
                GetSeatsResponseDto res = client.getSeats(request).get(stepTimeout, TimeUnit.MILLISECONDS);
                if (nodeSelector != null) {
                    nodeSelector.markSuccess(targetNodeId);
                }

                if (res.getLeaderId() != null && clusterEndpoints.containsNode(res.getLeaderId())) {
                    knownLeaderId.set(res.getLeaderId());
                    notifyLeaderDiscovered(res.getLeaderId(), DataSource.REAL);
                    if (connectionViewModel != null) {
                        connectionViewModel.applyLeaderHint(res.getLeaderId(), ClusterStatusClient.DataSource.REAL);
                    }
                }
                return res;

            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                if (cause instanceof NotLeaderException nle) {
                    if (nodeSelector != null) {
                        nodeSelector.markSuccess(targetNodeId);
                    }
                    String hint = nle.getLeaderHint();
                    if (hint != null && clusterEndpoints.containsNode(hint) && !hint.equals(targetNodeId)
                            && !visitedNodes.contains(hint) && redirectCount < redirectPolicy.maxRedirects()) {
                        redirectCount++;
                        targetNodeId = hint;
                        knownLeaderId.set(hint);
                        if (connectionViewModel != null) {
                            connectionViewModel.applyLeaderHint(hint, ClusterStatusClient.DataSource.REAL);
                        }
                        continue;
                    }
                    // Nếu Follower chưa biết Leader mới (hint=null lúc đang bầu cử), chờ ngắn rồi thử node kế tiếp
                    long remainingAfter = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
                    String nextNode = (redirectCount < redirectPolicy.maxRedirects() && remainingAfter > 500)
                            ? findNextFailoverNode(visitedNodes) : null;
                    if (nextNode != null) {
                        redirectCount++;
                        try {
                            Thread.sleep(300);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw new CompletionException(ie);
                        }
                        targetNodeId = nextNode;
                        continue;
                    }
                } else {
                    String errMsg = cause.getMessage() != null ? cause.getMessage() : "";
                    long remainingAfter = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
                    if (isStaleSocketEof(cause) && remainingAfter > 300 && staleRetriedNodes.add(targetNodeId)) {
                        visitedNodes.remove(targetNodeId);
                        continue;
                    }
                    if (errMsg.contains("READ_UNAVAILABLE")) {
                        // Leader mới bầu chưa kịp xác nhận Quorum ReadIndex: chờ 400ms rồi thử lại 1 lần
                        if (redirectCount < redirectPolicy.maxRedirects() && remainingAfter > 600) {
                            redirectCount++;
                            visitedNodes.remove(targetNodeId);
                            try {
                                Thread.sleep(400);
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                throw new CompletionException(ie);
                            }
                            continue;
                        }
                    }
                    if (nodeSelector != null) {
                        nodeSelector.markFailed(targetNodeId);
                    }
                    if (targetNodeId.equals(knownLeaderId.get())) {
                        resetKnownLeader();
                    }
                    String nextNode = remainingAfter > 300 ? findNextFailoverNode(visitedNodes) : null;
                    if (nextNode != null) {
                        targetNodeId = nextNode;
                        continue;
                    }
                }
                throw new CompletionException(cause);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
            } catch (Exception e) {
                if (nodeSelector != null) {
                    nodeSelector.markFailed(targetNodeId);
                }
                if (targetNodeId.equals(knownLeaderId.get())) {
                    resetKnownLeader();
                }
                long remainingAfter = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
                String nextNode = remainingAfter > 300 ? findNextFailoverNode(visitedNodes) : null;
                if (nextNode != null) {
                    targetNodeId = nextNode;
                    continue;
                }
                throw new CompletionException(e);
            }
        }
    }

    // =========================================================================
    // CANCEL_TICKET VÀ GET_REQUEST_RESULT (TASK TV1-D23)
    // =========================================================================

    @Override
    public CompletableFuture<CancelTicketResponseDto> cancel(CancelTicketRequestDto request) {
        if (request == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("request không được null"));
        }
        String requestId = request.getRequestId();
        if (requestId == null || requestId.isBlank()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("requestId không được null hoặc rỗng"));
        }
        return CompletableFuture.supplyAsync(() -> executeCancelWithRedirect(request), executor);
    }

    private CancelTicketResponseDto executeCancelWithRedirect(CancelTicketRequestDto request) {
        long startTime = System.currentTimeMillis();
        Set<String> staleRetriedNodes = new HashSet<>();
        String requestId = request.getRequestId();
        Set<String> visitedNodes = new LinkedHashSet<>();
        int redirectCount = 0;

        String targetNodeId = knownLeaderId.get();
        if (targetNodeId == null || !clusterEndpoints.containsNode(targetNodeId)) {
            if (nodeSelector != null) {
                try {
                    NodeEndpoint sel = nodeSelector.selectNode();
                    targetNodeId = sel.nodeId();
                } catch (Exception e) {
                    targetNodeId = clusterEndpoints.getDefaultNodeId();
                }
            } else {
                targetNodeId = clusterEndpoints.getDefaultNodeId();
            }
        }

        while (true) {
            long elapsed = System.currentTimeMillis() - startTime;
            if (elapsed >= redirectPolicy.totalTimeoutMs()) {
                logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "TOTAL_TIMEOUT_EXCEEDED", "TIMEOUT_UNKNOWN");
                return new CancelTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        request.getTicketId(),
                        "TIMEOUT_UNKNOWN",
                        null,
                        false,
                        null,
                        "Hết thời gian chờ tổng thể (" + redirectPolicy.totalTimeoutMs() + "ms) khi thực hiện chuyển hướng"
                );
            }

            if (visitedNodes.contains(targetNodeId)) {
                logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "REDIRECT_LOOP_DETECTED", "TIMEOUT_UNKNOWN");
                return new CancelTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        request.getTicketId(),
                        "TIMEOUT_UNKNOWN",
                        null,
                        false,
                        null,
                        "Phát hiện vòng lặp chuyển hướng qua node " + targetNodeId
                );
            }
            visitedNodes.add(targetNodeId);

            if (redirectCount >= redirectPolicy.maxRedirects()) {
                logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "MAX_REDIRECTS_EXCEEDED", "TIMEOUT_UNKNOWN");
                return new CancelTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        request.getTicketId(),
                        "TIMEOUT_UNKNOWN",
                        null,
                        false,
                        null,
                        "Đã vượt quá số lần chuyển hướng tối đa (" + redirectPolicy.maxRedirects() + ")"
                );
            }

            BookingClient client = getOrCreateClient(targetNodeId);
            CancelTicketResponseDto res;
            try {
                long remainingMs = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
                long stepTimeout = Math.min(redirectPolicy.stepTimeoutMs(), Math.max(50, remainingMs));
                res = client.cancel(request).get(stepTimeout, TimeUnit.MILLISECONDS);
                if (nodeSelector != null) {
                    nodeSelector.markSuccess(targetNodeId);
                }
            } catch (TimeoutException te) {
                if (nodeSelector != null) {
                    nodeSelector.markFailed(targetNodeId);
                }
                if (targetNodeId.equals(knownLeaderId.get())) {
                    resetKnownLeader();
                    notifySearchingLeader();
                }
                long remainingAfter = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
                String nextNode = remainingAfter > 300 ? findNextFailoverNode(visitedNodes) : null;
                if (nextNode != null) {
                    logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, nextNode, redirectCount,
                            "STEP_TIMEOUT_FAILOVER", "RETRY_NEXT_NODE");
                    targetNodeId = nextNode;
                    continue;
                }
                logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "STEP_TIMEOUT", "TIMEOUT_UNKNOWN");
                return new CancelTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        request.getTicketId(),
                        "TIMEOUT_UNKNOWN",
                        null,
                        false,
                        null,
                        "Hết thời gian chờ tại node " + targetNodeId
                );
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return new CancelTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        request.getTicketId(),
                        "INTERRUPTED",
                        null,
                        false,
                        null,
                        "Bị gián đoạn khi hủy vé"
                );
            } catch (Exception e) {
                Throwable cause = (e instanceof ExecutionException) && e.getCause() != null ? e.getCause() : e;
                long remainingAfter = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
                if (isStaleSocketEof(cause) && remainingAfter > 300 && staleRetriedNodes.add(targetNodeId)) {
                    // Socket keep-alive bị server đóng sau 15s idle (clean EOF) -> mở socket mới thử lại đúng node này 1 lần
                    visitedNodes.remove(targetNodeId);
                    logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, targetNodeId, redirectCount,
                            "STALE_SOCKET_EOF_RETRY", "RETRY_SAME_NODE");
                    continue;
                }
                if (nodeSelector != null) {
                    nodeSelector.markFailed(targetNodeId);
                }
                if (targetNodeId.equals(knownLeaderId.get())) {
                    resetKnownLeader();
                    notifySearchingLeader();
                }
                String nextNode = remainingAfter > 300 ? findNextFailoverNode(visitedNodes) : null;
                if (nextNode != null) {
                    logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, nextNode, redirectCount,
                            "CONNECTION_ERROR_FAILOVER: " + cause.getMessage(), "RETRY_NEXT_NODE");
                    targetNodeId = nextNode;
                    continue;
                }
                logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "CONNECTION_ERROR: " + cause.getMessage(), ERROR_CONNECTION_FAILED);
                return new CancelTicketResponseDto(
                        requestId,
                        "UNKNOWN",
                        request.getTicketId(),
                        ERROR_CONNECTION_FAILED,
                        null,
                        false,
                        null,
                        "Lỗi kết nối tới node " + targetNodeId + ": " + cause.getMessage()
                );
            }

            if (res == null) {
                return new CancelTicketResponseDto(requestId, "UNKNOWN", request.getTicketId(),
                        "INTERNAL_ERROR", null, false, null, "Nhận phản hồi null từ node " + targetNodeId);
            }

            // Any node can acknowledge queue admission or relay an already applied queue result.
            if (res.getQueueNumber() != null) return res;
            if (res.isConfirmed()) {
                knownLeaderId.set(targetNodeId);
                notifyLeaderDiscovered(targetNodeId, DataSource.REAL);
                logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "CONFIRMED_BY_LEADER", "CONFIRMED");
                return res;
            }

            String reasonCode = res.getReasonCode();
            if (res.isRejected()
                    || "REQUEST_ID_CONFLICT".equalsIgnoreCase(reasonCode)
                    || "NO_QUORUM".equalsIgnoreCase(reasonCode)) {
                logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, targetNodeId, redirectCount,
                        "TERMINAL_STATUS: " + reasonCode, res.getOutcome());
                return res;
            }

            if ("NOT_LEADER".equalsIgnoreCase(reasonCode)) {
                String hint = res.getLeaderHint();
                if (hint == null || hint.isBlank()) {
                    if (targetNodeId.equals(knownLeaderId.get())) {
                        resetKnownLeader();
                        notifyLeaderLost(targetNodeId, "Node trả NOT_LEADER với hint rỗng");
                    }
                    notifySearchingLeader();
                    logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, "NONE", redirectCount,
                            "NOT_LEADER_HINT_NULL", ERROR_NOT_LEADER_UNRESOLVED);
                    return new CancelTicketResponseDto(
                            requestId,
                            "UNKNOWN",
                            request.getTicketId(),
                            ERROR_NOT_LEADER_UNRESOLVED,
                            null,
                            false,
                            null,
                            "Node " + targetNodeId + " trả NOT_LEADER nhưng không kèm leaderHint"
                    );
                }

                hint = hint.trim();
                if (!clusterEndpoints.containsNode(hint)) {
                    logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, hint, redirectCount,
                            "UNTRUSTED_LEADER_HINT: " + hint, ERROR_NOT_LEADER_UNRESOLVED);
                    return new CancelTicketResponseDto(
                            requestId,
                            "UNKNOWN",
                            request.getTicketId(),
                            ERROR_NOT_LEADER_UNRESOLVED,
                            null,
                            false,
                            null,
                            "leaderHint không tồn tại trong cluster: " + hint
                    );
                }

                redirectCount++;
                logStep(requestId, "N/A", "CANCEL_TICKET", targetNodeId, hint, redirectCount,
                        "REDIRECT_TO_HINT", "REDIRECTING");
                targetNodeId = hint;
                continue;
            }

            return res;
        }
    }

    @Override
    public CompletableFuture<GetRequestResultResponseDto> getRequestResult(String requestId) {
        if (requestId == null || requestId.isBlank()) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("requestId không được null hoặc rỗng"));
        }
        return CompletableFuture.supplyAsync(() -> executeGetRequestResultWithRedirect(requestId), executor);
    }

    private GetRequestResultResponseDto executeGetRequestResultWithRedirect(String requestId) {
        String targetNodeId = (knownLeaderId.get() != null) ? knownLeaderId.get() : clusterEndpoints.getDefaultNodeId();
        Set<String> staleRetriedNodes = new HashSet<>();
        Set<String> visitedNodes = new HashSet<>();
        int redirectCount = 0;
        long startTime = System.currentTimeMillis();

        while (true) {
            if (visitedNodes.contains(targetNodeId)) {
                logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, targetNodeId, redirectCount,
                        "REDIRECT_LOOP_DETECTED", "UNKNOWN");
                return GetRequestResultResponseDto.unknown(requestId);
            }

            if (redirectCount >= redirectPolicy.maxRedirects()) {
                logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, targetNodeId, redirectCount,
                        "MAX_REDIRECTS_EXCEEDED", "TIMEOUT_UNKNOWN");
                return GetRequestResultResponseDto.unknown(requestId);
            }

            visitedNodes.add(targetNodeId);

            BookingClient client;
            try {
                client = getOrCreateClient(targetNodeId);
            } catch (Exception e) {
                if (nodeSelector != null) {
                    nodeSelector.markFailed(targetNodeId);
                }
                logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, targetNodeId, redirectCount,
                        "CLIENT_INIT_FAILED: " + e.getMessage(), "CONNECTION_FAILED");
                return GetRequestResultResponseDto.unknown(requestId);
            }

            long remainingMs = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
            long stepTimeout = Math.min(redirectPolicy.stepTimeoutMs(), Math.max(50, remainingMs));

            try {
                GetRequestResultResponseDto res = client.getRequestResult(requestId).get(stepTimeout, TimeUnit.MILLISECONDS);
                if (res != null) {
                    if (!"UNKNOWN".equalsIgnoreCase(res.getState())) {
                        knownLeaderId.set(targetNodeId);
                    }
                    logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, targetNodeId, redirectCount,
                            "RESULT_STATE: " + res.getState(), res.getState());
                    return res;
                }
                return GetRequestResultResponseDto.unknown(requestId);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() != null ? e.getCause() : e;
                if (cause instanceof NotLeaderException nle) {
                    String hint = nle.getLeaderHint();
                    if (hint != null && !hint.isBlank()) {
                        hint = hint.trim();
                        if (clusterEndpoints.containsNode(hint)) {
                            knownLeaderId.set(hint);
                            redirectCount++;
                            logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, hint, redirectCount,
                                    "REDIRECT_TO_HINT", "REDIRECTING");
                            targetNodeId = hint;
                            continue;
                        }
                    }
                    logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, "NONE", redirectCount,
                            "NOT_LEADER_HINT_NULL", "NOT_LEADER_UNRESOLVED");
                    return GetRequestResultResponseDto.unknown(requestId);
                }
                long remainingAfter = redirectPolicy.totalTimeoutMs() - (System.currentTimeMillis() - startTime);
                if (isStaleSocketEof(cause) && remainingAfter > 300 && staleRetriedNodes.add(targetNodeId)) {
                    visitedNodes.remove(targetNodeId);
                    logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, targetNodeId, redirectCount,
                            "STALE_SOCKET_EOF_RETRY", "RETRY_SAME_NODE");
                    continue;
                }
                if (nodeSelector != null) {
                    nodeSelector.markFailed(targetNodeId);
                }
                logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, targetNodeId, redirectCount,
                        "EXECUTION_ERROR: " + cause.getMessage(), "UNKNOWN");
                return GetRequestResultResponseDto.unknown(requestId);
            } catch (TimeoutException te) {
                logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, targetNodeId, redirectCount,
                        "STEP_TIMEOUT", "TIMEOUT_UNKNOWN");
                return GetRequestResultResponseDto.unknown(requestId);
            } catch (Exception e) {
                logStep(requestId, "N/A", "GET_REQUEST_RESULT", targetNodeId, targetNodeId, redirectCount,
                        "ERROR: " + e.getMessage(), "UNKNOWN");
                return GetRequestResultResponseDto.unknown(requestId);
            }
        }
    }

    // =========================================================================
    // LOGGING VÀ TIỆN ÍCH
    // =========================================================================

    private void logStep(String requestId, String messageId, String type, String fromNode, String toNode,
                         int redirectCount, String reason, String outcome) {
        String line = String.format("[REDIRECT-CLIENT] requestId=%s, messageId=%s, type=%s, from=%s -> to=%s, redirectCount=%d, reason=%s, outcome=%s",
                requestId, messageId, type, fromNode, toNode, redirectCount, reason, outcome);
        LOGGER.log(System.Logger.Level.INFO, line);
        System.out.println(line);
    }

    @Override
    public void close() {
        executor.shutdownNow();
        for (BookingClient client : clientCache.values()) {
            if (client instanceof AutoCloseable ac) {
                try {
                    ac.close();
                } catch (Exception ignored) {
                }
            }
        }
        clientCache.clear();
    }
}
