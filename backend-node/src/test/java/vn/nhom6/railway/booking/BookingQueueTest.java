package vn.nhom6.railway.booking;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import vn.nhom6.railway.protocol.codec.MessageCodec;
import vn.nhom6.railway.protocol.dto.MessageEnvelope;
import vn.nhom6.railway.protocol.dto.MessageType;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BookingQueueTest {

    @Test
    @DisplayName("FIFO admission assigns shared sequence across BOOK_TICKET and CANCEL_TICKET and drains in order on Leader recovery")
    void fifoAdmissionAndDrainAcrossBookAndCancel() throws Exception {
        InMemoryQueueDb db = new InMemoryQueueDb();
        AtomicBoolean leader = new AtomicBoolean(false);
        List<String> executedOrder = new ArrayList<>();
        AtomicLong logIndex = new AtomicLong(10);

        try (BookingQueue queue = new BookingQueue("node-3", db::openConnection, req -> {
            executedOrder.add(req.getType().name() + ":" + req.getPayload().get("requestId").asText());
            long idx = logIndex.incrementAndGet();
            var payload = MessageCodec.getMapper().createObjectNode();
            payload.put("requestId", req.getPayload().get("requestId").asText());
            payload.put("appliedLogIndex", idx);
            if (req.getType() == MessageType.BOOK_TICKET) {
                String seat = req.getPayload().get("seatId").asText();
                payload.put("tripId", "SE-001").put("seatId", seat);
                boolean firstBook = executedOrder.stream().filter(s -> s.startsWith("BOOK_TICKET:")).count() == 1;
                if (firstBook) {
                    payload.put("outcome", "CONFIRMED").put("ticketId", "TK-001").putNull("reasonCode");
                } else {
                    payload.put("outcome", "REJECTED").putNull("ticketId").put("reasonCode", "SEAT_ALREADY_BOOKED");
                }
                return MessageEnvelope.createResponse(req.getMessageId(), MessageType.BOOK_TICKET_RESPONSE, "node-3", payload);
            }
            payload.put("ticketId", req.getPayload().get("ticketId").asText())
                    .put("outcome", "CONFIRMED")
                    .putNull("reasonCode");
            return MessageEnvelope.createResponse(req.getMessageId(), MessageType.CANCEL_TICKET_RESPONSE, "node-3", payload);
        }, leader::get)) {
            String book1Id = UUID.randomUUID().toString();
            String book2Id = UUID.randomUUID().toString();
            String cancel3Id = UUID.randomUUID().toString();

            var book1Ack = queue.admit(bookRequest(book1Id, "G05", "An Nguyen"));
            var book2Ack = queue.admit(bookRequest(book2Id, "G05", "Binh Tran"));
            var cancel3Ack = queue.admit(cancelRequest(cancel3Id, "TK-001"));

            JsonNode p1 = asJson(book1Ack);
            JsonNode p2 = asJson(book2Ack);
            JsonNode p3 = asJson(cancel3Ack);

            assertEquals(MessageType.BOOK_TICKET_RESPONSE, book1Ack.getType());
            assertEquals("QUEUED", p1.get("outcome").asText());
            assertEquals(1L, p1.get("queueNumber").asLong());

            assertEquals(MessageType.BOOK_TICKET_RESPONSE, book2Ack.getType());
            assertEquals("QUEUED", p2.get("outcome").asText());
            assertEquals(2L, p2.get("queueNumber").asLong());

            assertEquals(MessageType.CANCEL_TICKET_RESPONSE, cancel3Ack.getType());
            assertEquals("QUEUED", p3.get("outcome").asText());
            assertEquals(3L, p3.get("queueNumber").asLong());

            // Idempotent retry returns the same sequence number
            var retryBook1 = queue.admit(bookRequest(book1Id, "G05", "An Nguyen"));
            assertEquals(1L, asJson(retryBook1).get("queueNumber").asLong());

            // Same requestId with different intent -> REQUEST_ID_CONFLICT
            var conflict = queue.admit(bookRequest(book1Id, "G07", "An Nguyen"));
            assertEquals(MessageType.ERROR_RESPONSE, conflict.getType());
            assertEquals("REQUEST_ID_CONFLICT", asJson(conflict).get("errorCode").asText());

            // Same requestId switching BOOK -> CANCEL -> REQUEST_ID_CONFLICT
            var crossTypeConflict = queue.admit(cancelRequest(book1Id, "TK-001"));
            assertEquals(MessageType.ERROR_RESPONSE, crossTypeConflict.getType());
            assertEquals("REQUEST_ID_CONFLICT", asJson(crossTypeConflict).get("errorCode").asText());

            // Leader recovers and drains all 3 items in strict FIFO order
            leader.set(true);
            queue.drainOnceForTest();

            assertEquals(List.of(
                    "BOOK_TICKET:" + book1Id,
                    "BOOK_TICKET:" + book2Id,
                    "CANCEL_TICKET:" + cancel3Id
            ), executedOrder);

            // Re-submitting after drain relays the applied Raft decision + queueNumber
            var settledBook1 = asJson(queue.admit(bookRequest(book1Id, "G05", "An Nguyen")));
            assertEquals("CONFIRMED", settledBook1.get("outcome").asText());
            assertEquals("TK-001", settledBook1.get("ticketId").asText());
            assertEquals(1L, settledBook1.get("queueNumber").asLong());

            var settledBook2 = asJson(queue.admit(bookRequest(book2Id, "G05", "Binh Tran")));
            assertEquals("REJECTED", settledBook2.get("outcome").asText());
            assertEquals("SEAT_ALREADY_BOOKED", settledBook2.get("reasonCode").asText());
            assertEquals(2L, settledBook2.get("queueNumber").asLong());

            var settledCancel3 = asJson(queue.admit(cancelRequest(cancel3Id, "TK-001")));
            assertEquals("CONFIRMED", settledCancel3.get("outcome").asText());
            assertEquals(3L, settledCancel3.get("queueNumber").asLong());
        }
    }

    @Test
    @DisplayName("Queue DB unavailable fails closed with TIMEOUT_UNKNOWN")
    void queueUnavailableReturnsTimeoutUnknown() {
        try (BookingQueue queue = new BookingQueue("node-1",
                () -> {
                    throw new SQLException("Connection refused");
                },
                req -> {
                    throw new AssertionError("Handler must not be called when queue is unreachable");
                },
                () -> true)) {
            String reqId = UUID.randomUUID().toString();
            var res = queue.admit(bookRequest(reqId, "G01", "An Nguyen"));
            assertEquals(MessageType.ERROR_RESPONSE, res.getType());
            assertEquals("TIMEOUT_UNKNOWN", asJson(res).get("errorCode").asText());
        }
    }

    @Test
    @DisplayName("Drain retries head without skipping when Raft returns NO_QUORUM")
    void drainDoesNotSkipHeadOnNoQuorum() {
        InMemoryQueueDb db = new InMemoryQueueDb();
        AtomicBoolean quorumRestored = new AtomicBoolean(false);
        try (BookingQueue queue = new BookingQueue("node-1", db::openConnection, req -> {
            if (!quorumRestored.get()) {
                return MessageCodec.createErrorResponse(req.getMessageId(), "NO_QUORUM",
                        "No quorum", null, null, req.getPayload().get("requestId").asText(), "node-1");
            }
            var payload = MessageCodec.getMapper().createObjectNode();
            payload.put("requestId", req.getPayload().get("requestId").asText())
                    .put("tripId", "SE-001")
                    .put("seatId", "G01")
                    .put("outcome", "CONFIRMED")
                    .put("ticketId", "TK-100")
                    .put("appliedLogIndex", 42L)
                    .putNull("reasonCode");
            return MessageEnvelope.createResponse(req.getMessageId(), MessageType.BOOK_TICKET_RESPONSE, "node-1", payload);
        }, () -> true)) {
            String reqId = UUID.randomUUID().toString();
            queue.admit(bookRequest(reqId, "G01", "An Nguyen"));
            queue.drainOnceForTest();
            assertNull(db.rows.get(1L).result, "Head must remain pending when NO_QUORUM");

            quorumRestored.set(true);
            queue.drainOnceForTest();
            assertTrue(db.rows.get(1L).result != null && db.rows.get(1L).result.contains("CONFIRMED"));
        }
    }

    private static MessageEnvelope<JsonNode> bookRequest(String reqId, String seatId, String passenger) {
        var payload = MessageCodec.getMapper().createObjectNode();
        payload.put("requestId", reqId)
                .put("tripId", "SE-001")
                .put("seatId", seatId)
                .put("passengerName", passenger);
        return MessageEnvelope.createRequest(MessageType.BOOK_TICKET, "client-test", payload);
    }

    private static MessageEnvelope<JsonNode> cancelRequest(String reqId, String ticketId) {
        var payload = MessageCodec.getMapper().createObjectNode();
        payload.put("requestId", reqId).put("ticketId", ticketId);
        return MessageEnvelope.createRequest(MessageType.CANCEL_TICKET, "client-test", payload);
    }

    private static JsonNode asJson(MessageEnvelope<?> env) {
        return MessageCodec.getMapper().valueToTree(env.getPayload());
    }

    private static final class InMemoryQueueDb {
        static final class Row {
            final long seq;
            final String requestId;
            final String commandType;
            final String intent;
            String result;

            Row(long seq, String requestId, String commandType, String intent) {
                this.seq = seq;
                this.requestId = requestId;
                this.commandType = commandType;
                this.intent = intent;
            }
        }

        final Map<Long, Row> rows = new LinkedHashMap<>();
        final Map<String, Row> byRequestId = new LinkedHashMap<>();
        long nextSeq = 1L;

        Connection openConnection() {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "setAutoCommit", "commit", "rollback", "close" -> null;
                        case "createStatement" -> createStatement();
                        case "prepareStatement" -> prepareStatement((String) args[0]);
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }

        private Statement createStatement() {
            return (Statement) Proxy.newProxyInstance(
                    Statement.class.getClassLoader(),
                    new Class<?>[]{Statement.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "execute" -> true;
                        case "executeQuery" -> {
                            String sql = (String) args[0];
                            if (sql.contains("pg_try_advisory_xact_lock")) {
                                yield singleRowResultSet(Map.of(1, Boolean.TRUE));
                            }
                            Row head = rows.values().stream().filter(r -> r.result == null).findFirst().orElse(null);
                            if (head == null) {
                                yield emptyResultSet();
                            }
                            yield singleRowResultSet(Map.of(1, head.seq, 2, head.commandType, 3, head.intent));
                        }
                        case "close" -> null;
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }

        private PreparedStatement prepareStatement(String sql) {
            Map<Integer, Object> params = new LinkedHashMap<>();
            return (PreparedStatement) Proxy.newProxyInstance(
                    PreparedStatement.class.getClassLoader(),
                    new Class<?>[]{PreparedStatement.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "setString", "setLong" -> {
                            params.put((Integer) args[0], args[1]);
                            yield null;
                        }
                        case "executeUpdate" -> {
                            if (sql.contains("INSERT INTO booking_queue")) {
                                String reqId = (String) params.get(1);
                                if (!byRequestId.containsKey(reqId)) {
                                    Row row = new Row(nextSeq++, reqId, (String) params.get(2), (String) params.get(3));
                                    rows.put(row.seq, row);
                                    byRequestId.put(reqId, row);
                                    yield 1;
                                }
                                yield 0;
                            }
                            if (sql.contains("UPDATE booking_queue SET result")) {
                                Row row = rows.get((Long) params.get(2));
                                if (row != null) {
                                    row.result = (String) params.get(1);
                                    yield 1;
                                }
                                yield 0;
                            }
                            yield 0;
                        }
                        case "executeQuery" -> {
                            Row row = byRequestId.get((String) params.get(1));
                            if (row == null) {
                                yield emptyResultSet();
                            }
                            Map<Integer, Object> values = new LinkedHashMap<>();
                            values.put(1, row.seq);
                            values.put(2, row.commandType);
                            values.put(3, row.intent);
                            values.put(4, row.result);
                            yield singleRowResultSet(values);
                        }
                        case "close" -> null;
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }

        private static ResultSet emptyResultSet() {
            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[]{ResultSet.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "next" -> false;
                        case "close" -> null;
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }

        private static ResultSet singleRowResultSet(Map<Integer, Object> values) {
            AtomicBoolean consumed = new AtomicBoolean(false);
            return (ResultSet) Proxy.newProxyInstance(
                    ResultSet.class.getClassLoader(),
                    new Class<?>[]{ResultSet.class},
                    (proxy, method, args) -> switch (method.getName()) {
                        case "next" -> consumed.compareAndSet(false, true);
                        case "getLong" -> ((Number) values.get((Integer) args[0])).longValue();
                        case "getString" -> (String) values.get((Integer) args[0]);
                        case "getBoolean" -> Boolean.TRUE.equals(values.get((Integer) args[0]));
                        case "close" -> null;
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }
    }
}
