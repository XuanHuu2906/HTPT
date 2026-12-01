package vn.nhom6.railway.networking;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vn.nhom6.railway.protocol.codec.MessageCodec;
import vn.nhom6.railway.protocol.dto.BookTicketRequestDto;
import vn.nhom6.railway.protocol.dto.ErrorResponseDto;
import vn.nhom6.railway.protocol.dto.FrameCodec;
import vn.nhom6.railway.protocol.dto.MessageEnvelope;
import vn.nhom6.railway.protocol.dto.MessageType;
import vn.nhom6.railway.raft.core.Role;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Network Operations Dress Rehearsal: 6 Clients + Leader Failover + Reconnect (TV3-D30)")
public class NetworkDressRehearsalTest {

    private static final Logger LOGGER = Logger.getLogger(NetworkDressRehearsalTest.class.getName());
    private static final List<String> NODE_IDS = List.of("node-1", "node-2", "node-3", "node-4", "node-5");

    private final Map<String, TcpServer> servers = new LinkedHashMap<>();
    private final Map<String, MessageDispatcher> dispatchers = new LinkedHashMap<>();
    private final Map<String, Integer> ports = new LinkedHashMap<>();
    private final Map<String, FakeBookingService> services = new LinkedHashMap<>();
    private final AtomicReference<String> currentLeader = new AtomicReference<>("node-1");

    @AfterEach
    void tearDown() {
        for (TcpServer server : servers.values()) {
            try {
                server.stop();
            } catch (Exception ignored) {
            }
        }
        servers.clear();
        dispatchers.clear();
        ports.clear();
        services.clear();
    }

    @Test
    @DisplayName("Observe socket errors across 6 concurrent clients, leader failover, and idempotent reconnect")
    void testSixClientsFailoverAndReconnectNetworkObservation() throws Exception {
        // 1. Start 5-node TCP cluster with shared cluster role view + real MessageDispatcher + TcpServer
        for (String nodeId : NODE_IDS) {
            FakeBookingService bookingService = new FakeBookingService(nodeId);
            services.put(nodeId, bookingService);

            HandlerRegistry registry = new HandlerRegistry()
                    .register(MessageType.BOOK_TICKET, new BookTicketHandler(bookingService, nodeId))
                    .register(MessageType.GET_SEATS, new GetSeatsHandler(bookingService, nodeId))
                    .register(MessageType.GET_REQUEST_RESULT,
                            new GetRequestResultHandler(bookingService, nodeId, null));

            LeaderRouter router = new LeaderRouter(nodeId, () -> {
                String leaderId = currentLeader.get();
                Role role = nodeId.equals(leaderId)
                        ? Role.LEADER
                        : Role.FOLLOWER;
                return new LeaderRouter.RoleSnapshot(role, 2L, leaderId);
            });

            MessageDispatcher dispatcher = new MessageDispatcher(
                    registry, MessageDispatcher.ChannelType.CLIENT, nodeId, router);
            dispatchers.put(nodeId, dispatcher);

            TcpServer server = new TcpServer("127.0.0.1", 0, 16, 4000);
            server.setMessageHandler(dispatcher);
            server.start();
            servers.put(nodeId, server);
            ports.put(nodeId, server.getPort());
        }

        List<String> networkLog = Collections.synchronizedList(new ArrayList<>());

        // Phase 1: 6 concurrent clients contend for G05 starting on follower node-2 -> observe NOT_LEADER + redirect
        ExecutorService pool = Executors.newFixedThreadPool(6);
        try {
            CountDownLatch startGate = new CountDownLatch(1);
            List<Future<String>> futures = new ArrayList<>();
            for (int i = 1; i <= 6; i++) {
                final String clientId = "client-" + i;
                final String requestId = UUID.randomUUID().toString();
                Callable<String> task = () -> {
                    startGate.await(3, TimeUnit.SECONDS);
                    String targetNode = "node-2"; // intentionally hit follower first
                    for (int attempt = 1; attempt <= 3; attempt++) {
                        MessageEnvelope<BookTicketRequestDto> req = MessageEnvelope.createRequest(
                                MessageType.BOOK_TICKET,
                                clientId,
                                new BookTicketRequestDto(requestId, "SE-001", "G05", "Passenger " + clientId)
                        );
                        MessageEnvelope<JsonNode> resp = sendTcp(targetNode, req, 2000);
                        if (resp.getType() == MessageType.ERROR_RESPONSE) {
                            ErrorResponseDto err = MessageCodec.decodePayload(resp, ErrorResponseDto.class);
                            networkLog.add(String.format("[%s] attempt=%d target=%s error=%s hint=%s reqId=%s msgId=%s",
                                    clientId, attempt, targetNode, err.getErrorCode(), err.getLeaderHint(),
                                    requestId, req.getMessageId()));
                            if ("NOT_LEADER".equals(err.getErrorCode()) && err.getLeaderHint() != null) {
                                targetNode = err.getLeaderHint();
                                continue;
                            }
                            return err.getErrorCode();
                        }
                        String outcome = resp.getPayload().get("outcome").asText();
                        networkLog.add(String.format("[%s] attempt=%d target=%s outcome=%s reqId=%s msgId=%s",
                                clientId, attempt, targetNode, outcome, requestId, req.getMessageId()));
                        return outcome;
                    }
                    return "EXHAUSTED";
                };
                futures.add(pool.submit(task));
            }

            startGate.countDown();
            int confirmed = 0;
            int rejected = 0;
            for (Future<String> f : futures) {
                String res = f.get(10, TimeUnit.SECONDS);
                if ("CONFIRMED".equals(res)) confirmed++;
                else if ("REJECTED".equals(res)) rejected++;
            }
            assertEquals(1, confirmed, "Exactly 1 of 6 concurrent clients must win G05");
            assertEquals(5, rejected, "Remaining 5 clients must receive business REJECTED");
        } finally {
            pool.shutdownNow();
        }

        assertTrue(dispatchers.get("node-2").getNetworkObservationSnapshot().notLeaderRedirectCount() >= 6,
                "Follower node-2 must record NOT_LEADER redirects during Phase 1");

        // Phase 2: Leader Failover + Packet Drop + Socket ConnectException + Reconnect with same requestId
        String failoverReqId = UUID.randomUUID().toString();
        AtomicBoolean dropOnce = new AtomicBoolean(true);
        dispatchers.get("node-1").setResponseFilterHook((responder, sender, req, resp) ->
                !(req.getType() == MessageType.BOOK_TICKET && dropOnce.compareAndSet(true, false)));

        // 2a. Simulate response loss -> client observes SocketTimeoutException (UNKNOWN)
        MessageEnvelope<BookTicketRequestDto> reqAttempt1 = MessageEnvelope.createRequest(
                MessageType.BOOK_TICKET,
                "client-failover",
                new BookTicketRequestDto(failoverReqId, "SE-001", "G07", "Failover Guest")
        );
        assertThrows(SocketTimeoutException.class, () -> sendTcp("node-1", reqAttempt1, 250));
        networkLog.add("[client-failover] attempt=1 target=node-1 socketError=SocketTimeoutException state=UNKNOWN reqId="
                + failoverReqId + " msgId=" + reqAttempt1.getMessageId());

        // 2b. Stop old leader node-1 & elect node-3 as new leader -> client hitting node-1 observes ConnectException
        servers.get("node-1").stop();
        currentLeader.set("node-3");

        MessageEnvelope<BookTicketRequestDto> reqAttempt2 = MessageEnvelope.createRequest(
                MessageType.BOOK_TICKET,
                "client-failover",
                new BookTicketRequestDto(failoverReqId, "SE-001", "G07", "Failover Guest")
        );
        assertNotEquals(reqAttempt1.getMessageId(), reqAttempt2.getMessageId());
        assertThrows(IOException.class, () -> sendTcp("node-1", reqAttempt2, 500));
        networkLog.add("[client-failover] attempt=2 target=node-1 socketError=ConnectException/IOException reqId="
                + failoverReqId + " msgId=" + reqAttempt2.getMessageId());

        // 2c. Reconnect to new leader node-3 keeping exact same requestId and fresh messageId -> CONFIRMED
        MessageEnvelope<BookTicketRequestDto> reqAttempt3 = MessageEnvelope.createRequest(
                MessageType.BOOK_TICKET,
                "client-failover",
                new BookTicketRequestDto(failoverReqId, "SE-001", "G07", "Failover Guest")
        );
        assertNotEquals(reqAttempt2.getMessageId(), reqAttempt3.getMessageId());
        MessageEnvelope<JsonNode> reconnectResp = sendTcp("node-3", reqAttempt3, 2000);
        assertEquals(MessageType.BOOK_TICKET_RESPONSE, reconnectResp.getType());
        assertEquals("CONFIRMED", reconnectResp.getPayload().get("outcome").asText());
        assertEquals(failoverReqId, reconnectResp.getPayload().get("requestId").asText());
        assertEquals(reqAttempt3.getMessageId(), reconnectResp.getCorrelationId());
        networkLog.add("[client-failover] attempt=3 target=node-3 reconnect=CONFIRMED reqId="
                + failoverReqId + " msgId=" + reqAttempt3.getMessageId());

        // Print complete network observation table for D30 evidence log
        LOGGER.info("=== TV3-D30 NETWORK REHEARSAL EVENT LOG ===");
        networkLog.forEach(LOGGER::info);
        for (String nodeId : NODE_IDS) {
            MessageDispatcher.NetworkObservationSnapshot snap = dispatchers.get(nodeId).getNetworkObservationSnapshot();
            LOGGER.info("OBS " + snap);
        }
        LOGGER.info("D30_RELEASE_SMOKE=PASS; G8_PHYSICAL_LAN_FAILOVER=DEFERRED_TO_G8");

        assertTrue(dispatchers.get("node-1").getNetworkObservationSnapshot().droppedCount() >= 1);
        assertTrue(dispatchers.get("node-3").getNetworkObservationSnapshot().completedCount() >= 1);
    }

    private MessageEnvelope<JsonNode> sendTcp(String nodeId, MessageEnvelope<?> req, int readTimeoutMs)
            throws IOException {
        Integer port = ports.get(nodeId);
        assertNotNull(port, "Missing port for " + nodeId);
        try (Socket socket = new Socket()) {
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(readTimeoutMs);
            socket.connect(new InetSocketAddress("127.0.0.1", port), 1000);
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();
            FrameCodec.writeMessage(out, req);
            byte[] respBytes = FrameCodec.readFrame(in);
            return MessageCodec.decode(respBytes);
        }
    }
}
