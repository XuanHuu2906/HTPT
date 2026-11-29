package vn.nhom6.railway.networking;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Pre-Demo Check Script & Dispatcher Readiness Tests (TV3-D29)")
public class PreDemoCheckScriptTest {

    @Test
    @DisplayName("MessageDispatcher exposes non-breaking pre-demo readiness and bind host validation helpers")
    void testMessageDispatcherPreDemoReadinessHelpers() {
        HandlerRegistry registry = new HandlerRegistry();
        MessageDispatcher dispatcher = new MessageDispatcher(registry, MessageDispatcher.ChannelType.CLIENT, "node-1");

        MessageDispatcher.EndpointReadiness readiness = dispatcher.describeEndpointReadiness();
        assertEquals("node-1", readiness.nodeId());
        assertEquals(MessageDispatcher.ChannelType.CLIENT, readiness.channelType());
        assertEquals(1, readiness.frozenProtocolVersion());
        assertFalse(readiness.leaderRouterConfigured());
        assertEquals(0, readiness.activeInFlightCount());
        assertNotNull(readiness.metrics());

        assertTrue(MessageDispatcher.isValidLanBindAddress("0.0.0.0"));
        assertTrue(MessageDispatcher.isValidLanBindAddress("127.0.0.1"));
        assertTrue(MessageDispatcher.isValidLanBindAddress("192.168.50.11"));
        assertFalse(MessageDispatcher.isValidLanBindAddress(null));
        assertFalse(MessageDispatcher.isValidLanBindAddress("   "));
        assertFalse(MessageDispatcher.isValidLanBindAddress("192.168.50.11 bad"));
    }

    @Test
    @DisplayName("scripts/check-ports.sh passes --mode self-test without modifying code")
    void testCheckPortsScriptSelfTest() throws Exception {
        Path fromRoot = Path.of("scripts/check-ports.sh");
        Path fromBackend = Path.of("../scripts/check-ports.sh");
        Path scriptPath = Files.exists(fromRoot) ? fromRoot : fromBackend;
        assertTrue(Files.exists(scriptPath), "scripts/check-ports.sh must exist");

        ProcessBuilder pb = new ProcessBuilder("bash", scriptPath.toAbsolutePath().toString(), "--mode", "self-test");
        pb.redirectErrorStream(true);
        Process process = pb.start();
        String output;
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            output = reader.lines().collect(Collectors.joining("\n"));
        }
        int exitCode = process.waitFor();

        assertEquals(0, exitCode, "check-ports.sh --mode self-test failed:\n" + output);
        assertTrue(output.contains("Self-test 1/4"), "Expected placeholder self-test output:\n" + output);
        assertTrue(output.contains("Self-test 2/4"), "Expected NODE_PEERS parser self-test output:\n" + output);
        assertTrue(output.contains("docker/lan.yml port bindings verified"), "Expected docker/lan.yml check:\n" + output);
        assertTrue(output.contains("failures=0"), "Expected zero failures:\n" + output);
    }
}
