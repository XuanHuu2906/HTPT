package vn.nhom6.railway.networking;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import vn.nhom6.railway.protocol.codec.MessageCodec;
import vn.nhom6.railway.protocol.dto.AppendEntriesRequestDto;
import vn.nhom6.railway.protocol.dto.AppendEntriesResponseDto;
import vn.nhom6.railway.protocol.dto.FrameCodec;
import vn.nhom6.railway.protocol.dto.MessageEnvelope;
import vn.nhom6.railway.protocol.dto.MessageType;

import java.io.BufferedOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Verifies per-peer I/O bulkhead isolation in {@link RaftRpcClient}:
 * flooding a dead/blackholed peer must never starve or reject RPCs to healthy peers.
 */
class RaftRpcClientIsolationTest {

    @Test
    void deadPeerFloodNeverStarvesHealthyPeerExchange() throws Exception {
        try (ServerSocket healthyServer = new ServerSocket(0, 16, InetAddress.getLoopbackAddress())) {
            Thread responder = new Thread(() -> {
                try (Socket clientSocket = healthyServer.accept()) {
                    InputStream in = clientSocket.getInputStream();
                    OutputStream out = new BufferedOutputStream(clientSocket.getOutputStream());
                    while (!Thread.currentThread().isInterrupted()) {
                        byte[] frame = FrameCodec.readFrame(in);
                        MessageEnvelope<JsonNode> req = MessageCodec.decode(frame);
                        AppendEntriesResponseDto payload = new AppendEntriesResponseDto(2L, true, 5L);
                        MessageEnvelope<AppendEntriesResponseDto> resp = MessageEnvelope.createResponse(
                                req.getMessageId(), MessageType.APPEND_ENTRIES_RESPONSE, "node-3", payload);
                        FrameCodec.writeFrame(out, MessageCodec.encode(resp));
                    }
                } catch (Exception ignored) {
                    // Normal shutdown when client closes socket.
                }
            }, "healthy-peer-responder");
            responder.setDaemon(true);
            responder.start();

            // RFC 5737 TEST-NET-1 blackhole address + live healthy peer on loopback
            Map<String, InetSocketAddress> endpoints = Map.of(
                    "node-2", new InetSocketAddress("192.0.2.1", 9200),
                    "node-3", new InetSocketAddress("127.0.0.1", healthyServer.getLocalPort())
            );

            try (RaftRpcClient client = new RaftRpcClient("node-1", endpoints, 8, 1500, Duration.ofSeconds(2))) {
                AppendEntriesRequestDto heartbeat = new AppendEntriesRequestDto(
                        2L, "node-1", 5L, 2L, Collections.emptyList(), 5L);

                // Flood dead peer with 150 concurrent exchange() requests (exceeds old 128 shared queue)
                for (int i = 0; i < 150; i++) {
                    MessageEnvelope<AppendEntriesRequestDto> deadReq = MessageEnvelope.createRequest(
                            MessageType.APPEND_ENTRIES, "node-1", heartbeat);
                    client.exchange("node-2", deadReq);
                }

                // Healthy peer must still complete cleanly and rapidly without RejectedExecutionException or timeout
                for (int i = 0; i < 10; i++) {
                    MessageEnvelope<AppendEntriesRequestDto> liveReq = MessageEnvelope.createRequest(
                            MessageType.APPEND_ENTRIES, "node-1", heartbeat);
                    CompletableFuture<MessageEnvelope<JsonNode>> future = client.exchange("node-3", liveReq);
                    MessageEnvelope<JsonNode> response = future.get(2, TimeUnit.SECONDS);
                    assertNotNull(response);
                    assertEquals(MessageType.APPEND_ENTRIES_RESPONSE, response.getType());
                    assertEquals("node-3", response.getSenderId());
                }
            }
        }
    }
}
