package vn.nhom6.railway.booking;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import vn.nhom6.railway.protocol.codec.MessageCodec;
import vn.nhom6.railway.protocol.dto.BookTicketRequestDto;
import vn.nhom6.railway.protocol.dto.MessageEnvelope;
import vn.nhom6.railway.protocol.dto.MessageType;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Shared FIFO admission queue for BOOK_TICKET and CANCEL_TICKET.
 * The queue only establishes durable admission order; the Raft booking handler
 * remains the sole authority for ticket outcomes.
 */
public final class BookingQueue implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(BookingQueue.class.getName());
    private static final String SELECT_RECEIPT =
            "SELECT seq, command_type, intent::text, result::text FROM booking_queue WHERE request_id = ?::uuid";
    private static final Set<String> CANCEL_FIELDS = Set.of("requestId", "ticketId");
    private static final int MAX_DRAIN_PER_TICK = 50;
    private static final long POLL_INTERVAL_MS = 40;
    private static final long LEADER_WAIT_BUDGET_MS = 800;
    private static final long NON_LEADER_WAIT_BUDGET_MS = 320;

    @FunctionalInterface
    public interface ConnectionSupplier {
        Connection get() throws SQLException;
    }

    private final String nodeId;
    private final ConnectionSupplier connections;
    private final Function<MessageEnvelope<JsonNode>, MessageEnvelope<?>> handler;
    private final Callable<Boolean> isLeader;
    private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor(r -> {
        var thread = new Thread(r, "booking-queue");
        thread.setDaemon(true);
        return thread;
    });

    public BookingQueue(Map<String, String> env, String nodeId, BookingRequestHandler booking,
                        Callable<Boolean> isLeader) {
        this(nodeId, jdbcSupplier(env), booking::handleBooking, isLeader);
    }

    BookingQueue(String nodeId, ConnectionSupplier connections,
                 Function<MessageEnvelope<JsonNode>, MessageEnvelope<?>> handler,
                 Callable<Boolean> isLeader) {
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.connections = Objects.requireNonNull(connections, "connections");
        this.handler = Objects.requireNonNull(handler, "handler");
        this.isLeader = Objects.requireNonNull(isLeader, "isLeader");
    }

    private static ConnectionSupplier jdbcSupplier(Map<String, String> env) {
        String url = "jdbc:postgresql://" + env.get("BOOKING_QUEUE_HOST") + ":"
                + env.getOrDefault("BOOKING_QUEUE_PORT", "5432") + "/railway_queue";
        Properties credentials = new Properties();
        credentials.setProperty("user", "railway_queue");
        credentials.setProperty("password", Objects.requireNonNull(env.get("BOOKING_QUEUE_PASSWORD")));
        credentials.setProperty("connectTimeout", "2");
        credentials.setProperty("socketTimeout", "5");
        return () -> DriverManager.getConnection(url, credentials);
    }

    public void start() {
        ensureSchemaCompatibility();
        worker.scheduleWithFixedDelay(this::drain, 0, 250, TimeUnit.MILLISECONDS);
    }

    private void ensureSchemaCompatibility() {
        try (var db = connections.get();
             var stmt = db.createStatement()) {
            stmt.execute("""
                    ALTER TABLE booking_queue
                    ADD COLUMN IF NOT EXISTS command_type text NOT NULL DEFAULT 'BOOK_TICKET'
                    """);
        } catch (Exception ex) {
            LOG.log(Level.FINE, "Queue schema compatibility check deferred", ex);
        }
    }

    public MessageEnvelope<?> admit(MessageEnvelope<JsonNode> request) {
        if (request == null || (request.getType() != MessageType.BOOK_TICKET
                && request.getType() != MessageType.CANCEL_TICKET)) {
            return error(request, "INVALID_REQUEST", "Unsupported queued command type", null);
        }
        final MessageType requestType = request.getType();
        final String commandType = requestType.name();
        final MessageType responseType = requestType == MessageType.BOOK_TICKET
                ? MessageType.BOOK_TICKET_RESPONSE : MessageType.CANCEL_TICKET_RESPONSE;
        final String id;
        final ObjectNode intent;
        final String tripId;
        final String seatId;
        final String ticketId;
        try {
            if (requestType == MessageType.BOOK_TICKET) {
                BookTicketRequestDto dto = MessageCodec.decodePayload(request, BookTicketRequestDto.class);
                dto.validate();
                BookingCommand.requireValidTripId(dto.getTripId());
                BookingCommand.requireValidSeatId(dto.getSeatId());
                dto.setPassengerName(BookingCommand.requireValidPassengerName(dto.getPassengerName()));
                id = dto.getRequestId();
                tripId = dto.getTripId();
                seatId = dto.getSeatId();
                ticketId = null;
                intent = MessageCodec.getMapper().valueToTree(dto);
            } else {
                JsonNode payload = request.getPayload();
                if (payload == null || !payload.isObject() || payload.size() != CANCEL_FIELDS.size()) {
                    throw new IllegalArgumentException("Invalid CANCEL_TICKET payload");
                }
                for (String field : CANCEL_FIELDS) {
                    if (!payload.has(field) || !payload.get(field).isTextual()) {
                        throw new IllegalArgumentException("Missing field: " + field);
                    }
                }
                id = payload.get("requestId").asText();
                ticketId = payload.get("ticketId").asText();
                BookingCommand.requireValidRequestId(id);
                BookingCommand.requireValidTicketId(ticketId);
                tripId = null;
                seatId = null;
                intent = MessageCodec.getMapper().createObjectNode();
                intent.put("requestId", id);
                intent.put("ticketId", ticketId);
            }
        } catch (Exception invalid) {
            return error(request, "INVALID_REQUEST", "Invalid " + commandType + " intent", null);
        }

        try (var db = connections.get()) {
            db.setAutoCommit(false);
            // Serialize admission *through commit*. A sequence alone allows concurrent inversions.
            try (var lock = db.createStatement()) {
                lock.execute("SELECT pg_advisory_xact_lock(62001)");
            }
            try (var insert = db.prepareStatement("""
                    INSERT INTO booking_queue(request_id, command_type, intent)
                    VALUES (?::uuid, ?, ?::jsonb)
                    ON CONFLICT (request_id) DO NOTHING
                    """)) {
                insert.setString(1, id);
                insert.setString(2, commandType);
                insert.setString(3, intent.toString());
                insert.executeUpdate();
            }
            Receipt receipt = receipt(db, id);
            if (!receipt.commandType().equals(commandType) || !receipt.intent().equals(intent)) {
                db.rollback();
                return error(request, "REQUEST_ID_CONFLICT", "Different intent for this requestId", id);
            }
            db.commit();

            // Wake local drain immediately if this node is Leader, then poll briefly so healthy
            // clusters return the final Raft decision quickly without delaying degraded 2/5 mode.
            if (receipt.result() == null) {
                boolean leaderNow = isLeaderSafely();
                if (leaderNow) {
                    worker.execute(this::drain);
                }
                long budgetMs = leaderNow ? LEADER_WAIT_BUDGET_MS : NON_LEADER_WAIT_BUDGET_MS;
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(budgetMs);
                while (receipt.result() == null && System.nanoTime() < deadline) {
                    Thread.sleep(POLL_INTERVAL_MS);
                    receipt = receipt(db, id);
                }
            }
            if (receipt.result() != null) {
                var payload = receipt.result().deepCopy();
                if (payload.has("errorCode")) {
                    return MessageEnvelope.createResponse(request.getMessageId(), MessageType.ERROR_RESPONSE, nodeId, payload);
                }
                ((ObjectNode) payload).put("queueNumber", receipt.sequence());
                return MessageEnvelope.createResponse(request.getMessageId(), responseType, nodeId, payload);
            }
            var response = MessageCodec.getMapper().createObjectNode();
            response.put("requestId", id);
            if (requestType == MessageType.BOOK_TICKET) {
                response.put("tripId", tripId)
                        .put("seatId", seatId)
                        .putNull("ticketId");
            } else {
                response.put("ticketId", ticketId);
            }
            response.put("outcome", "QUEUED")
                    .put("queueNumber", receipt.sequence())
                    .putNull("appliedLogIndex")
                    .putNull("reasonCode");
            return MessageEnvelope.createResponse(request.getMessageId(), responseType, nodeId, response);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (Exception ex) {
            LOG.log(Level.WARNING, "Booking queue receipt unavailable", ex);
        }
        return error(request, "TIMEOUT_UNKNOWN", "Chưa lấy được số thứ tự. Thử lại cùng mã yêu cầu.", id);
    }

    private boolean isLeaderSafely() {
        try {
            return Boolean.TRUE.equals(isLeader.call());
        } catch (Exception ex) {
            return false;
        }
    }

    private record Receipt(long sequence, String commandType, JsonNode intent, JsonNode result) {}

    private static Receipt receipt(Connection db, String id) throws Exception {
        try (var query = db.prepareStatement(SELECT_RECEIPT)) {
            query.setString(1, id);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new SQLException("Missing booking queue receipt");
                var mapper = MessageCodec.getMapper();
                String result = row.getString(4);
                return new Receipt(
                        row.getLong(1),
                        row.getString(2),
                        mapper.readTree(row.getString(3)),
                        result == null ? null : mapper.readTree(result));
            }
        }
    }

    void drainOnceForTest() {
        drain();
    }

    private void drain() {
        for (int processed = 0; processed < MAX_DRAIN_PER_TICK; processed++) {
            if (!drainHead()) {
                return;
            }
        }
    }

    private boolean drainHead() {
        try {
            if (!isLeaderSafely()) return false;
            try (var db = connections.get()) {
                db.setAutoCommit(false);
                // An old Leader can still be in flight. Never skip the head or run two deliveries in parallel.
                try (var lock = db.createStatement();
                     var row = lock.executeQuery("SELECT pg_try_advisory_xact_lock(62002)")) {
                    row.next();
                    if (!row.getBoolean(1)) return false;
                }
                long seq;
                String commandType;
                JsonNode intent;
                try (var statement = db.createStatement();
                     var row = statement.executeQuery(
                             "SELECT seq, command_type, intent::text FROM booking_queue WHERE result IS NULL ORDER BY seq LIMIT 1")) {
                    if (!row.next()) return false;
                    seq = row.getLong(1);
                    commandType = row.getString(2);
                    intent = MessageCodec.getMapper().readTree(row.getString(3));
                }
                MessageType msgType = MessageType.valueOf(commandType);
                var request = MessageEnvelope.createRequest(msgType, nodeId, intent);
                var result = handler.apply(request);
                var payload = MessageCodec.getMapper().<JsonNode>valueToTree(result.getPayload());
                String outcome = payload.path("outcome").asText();
                boolean expectedResponse = (msgType == MessageType.BOOK_TICKET && result.getType() == MessageType.BOOK_TICKET_RESPONSE)
                        || (msgType == MessageType.CANCEL_TICKET && result.getType() == MessageType.CANCEL_TICKET_RESPONSE);
                boolean applied = expectedResponse
                        && payload.path("appliedLogIndex").asLong() > 0
                        && ("CONFIRMED".equals(outcome) || "REJECTED".equals(outcome));
                if (!applied && !"REQUEST_ID_CONFLICT".equals(payload.path("errorCode").asText())) {
                    return false;
                }
                try (var update = db.prepareStatement("UPDATE booking_queue SET result = ?::jsonb WHERE seq = ?")) {
                    update.setString(1, payload.toString());
                    update.setLong(2, seq);
                    update.executeUpdate();
                }
                db.commit();
                LOG.info("Booking queue completed #" + seq + " " + commandType + " " + outcome);
                return true;
            }
        } catch (Exception failure) {
            LOG.log(Level.WARNING, "Booking queue delivery will retry the head", failure);
            return false;
        }
    }

    private MessageEnvelope<?> error(MessageEnvelope<?> request, String code, String message, String id) {
        String corrId = request != null ? request.getMessageId() : null;
        return MessageCodec.createErrorResponse(corrId, code, message, null, null, id, nodeId);
    }

    @Override
    public void close() {
        worker.shutdownNow();
    }
}
