package vn.nhom6.railway.tests;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.Reader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import vn.nhom6.railway.networking.ElectionRuntime;
import vn.nhom6.railway.networking.NodeConfig;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TV6-D24 inventory plus TV6-D27 opt-in real Docker acceptance.
 * Default tests validate D23 templates and reporting with no Docker/network probes.
 * -Dlan.inventory.local=true performs read-only Windows/Docker inventory of THIS host.
 * Optional -Dlan.laptop=1..6 assigns this host only after operator confirmation.
 * Reports go to stdout/Surefire; no shared config, firewall, image or volume mutation.
 * D27: -Dacceptance.run=true -Dacceptance.candidate=<HEAD SHA>
 * -Dacceptance.image=<frozen image with revision label and iptables installed>
 * -Dacceptance.csv=<results.csv> -Dacceptance.phase=BASELINE|RETEST
 * creates a fresh five-node/five-PG project PER CASE, takes an exclusive machine-wide lock,
 * records every AC01-AC10, restores faults and removes only its own containers.
 * Named PG volumes are retained. No dev/LAN cluster is reused or reset.
 * CSV is written before JUnit fails on FAIL/BLOCKED; harness PASS != LAN G6 PASS.
 */
public class AcceptanceSuiteTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> VOTERS = Set.of("node-1", "node-2", "node-3", "node-4", "node-5");
    private static final Duration COMMAND_DEADLINE = Duration.ofSeconds(20);

    // Each subsection fails independently: access denied must not hide IP/hostname.
    private static final String WINDOWS_INVENTORY = """
            $ErrorActionPreference='Stop'
            [Console]::OutputEncoding=[Text.UTF8Encoding]::new($false)
            function Observe([scriptblock]$Read) {
                try { @{status='PASS'; data=@(& $Read)} }
                catch { @{status='BLOCKED'; reason=$_.Exception.Message} }
            }
            $physical=@(Get-NetAdapter -Physical | Where-Object Status -eq 'Up' | ForEach-Object ifIndex)
            $result=[ordered]@{
                hostname=[Environment]::MachineName
                capturedAt=[DateTime]::UtcNow.ToString('o')
                network=Observe {
                    Get-NetIPConfiguration | ForEach-Object {
                        $cfg=$_
                        foreach ($ip in @($cfg.IPv4Address)) {
                            if ($null -ne $ip.IPAddress) {
                                [pscustomobject]@{
                                    interface=$cfg.InterfaceAlias
                                    ipv4=$ip.IPAddress
                                    prefixLength=$ip.PrefixLength
                                    gateway=(@($cfg.IPv4DefaultGateway.NextHop) -join ',')
                                    physicalUp=($cfg.InterfaceIndex -in $physical)
                                }
                            }
                        }
                    }
                }
                connectionProfiles=Observe {
                    Get-NetConnectionProfile | Select-Object InterfaceAlias,
                        @{n='NetworkCategory';e={$_.NetworkCategory.ToString()}},
                        @{n='IPv4Connectivity';e={$_.IPv4Connectivity.ToString()}}
                }
                firewallProfiles=Observe {
                    Get-NetFirewallProfile -PolicyStore ActiveStore | Select-Object Name,
                        @{n='Enabled';e={$_.Enabled.ToString()}},
                        @{n='DefaultInboundAction';e={$_.DefaultInboundAction.ToString()}},
                        @{n='DefaultOutboundAction';e={$_.DefaultOutboundAction.ToString()}}
                }
                firewallPortRules=Observe {
                    Get-NetFirewallPortFilter -PolicyStore ActiveStore |
                        Where-Object { $_.Protocol -in @('TCP','6') -and
                            (@($_.LocalPort) -contains '9100' -or @($_.LocalPort) -contains '9200') } |
                        Get-NetFirewallRule | Select-Object DisplayName,
                            @{n='Enabled';e={$_.Enabled.ToString()}},
                            @{n='Direction';e={$_.Direction.ToString()}},
                            @{n='Action';e={$_.Action.ToString()}},
                            @{n='Profile';e={$_.Profile.ToString()}}
                }
            }
            $result | ConvertTo-Json -Depth 8 -Compress
            """;

    record CommandResult(List<String> command, int exitCode, boolean timedOut, String output) {
        String status() { return !timedOut && exitCode == 0 ? "PASS" : "BLOCKED"; }
        ObjectNode json() {
            ObjectNode node = JSON.createObjectNode();
            node.set("command", JSON.valueToTree(command));
            node.put("status", status()).put("exitCode", exitCode).put("timedOut", timedOut).put("output", output);
            return node;
        }
    }

    static CommandResult execute(List<String> command, Duration timeout, Path temporaryDirectory)
            throws IOException, InterruptedException {
        Path output = Files.createTempFile(temporaryDirectory, "inventory-", ".txt");
        Process process;
        try {
            process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.toFile()).start();
        } catch (IOException unavailable) {
            return new CommandResult(List.copyOf(command), -1, false, unavailable.toString());
        }
        boolean completed = false;
        try {
            completed = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            if (process.isAlive()) {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
        }
        // PowerShell explicitly emits UTF-8; Docker's selected output contains no credentials.
        return new CommandResult(List.copyOf(command), completed ? process.exitValue() : -1,
                !completed, Files.readString(output, StandardCharsets.UTF_8));
    }

    static Path repository() {
        Path path = Path.of("").toAbsolutePath();
        while (path != null && !Files.isRegularFile(path.resolve("AGENTS.md"))) { path = path.getParent(); }
        if (path == null) { throw new IllegalStateException("Cannot find repository root"); }
        return path;
    }

    static ArrayNode slots() {
        ArrayNode result = JSON.createArrayNode();
        for (int i = 1; i <= 6; i++) {
            ObjectNode slot = result.addObject();
            slot.put("laptop", i).put("raftVoter", i <= 5).put("status", "NOT_RUN");
            slot.put("nodeId", i <= 5 ? "node-" + i : "NONE");
            slot.put("hostname", "NOT_RUN").put("ipv4", "NOT_RUN").put("mask", "NOT_RUN");
            slot.put("firewall", "NOT_RUN").put("docker", "NOT_RUN");
            slot.put("reason", "No measurement from this physical laptop; template addresses are not observations.");
        }
        return result;
    }

    static String mask(int prefix) {
        if (prefix < 0 || prefix > 32) { throw new IllegalArgumentException("IPv4 prefix out of range"); }
        long bits = prefix == 0 ? 0 : (0xffffffffL << (32 - prefix)) & 0xffffffffL;
        return String.format("%d.%d.%d.%d", bits >>> 24, (bits >>> 16) & 255, (bits >>> 8) & 255, bits & 255);
    }

    static List<JsonNode> candidates(JsonNode observation) {
        List<JsonNode> result = new ArrayList<>();
        for (JsonNode nic : observation.path("network").path("data")) {
            String ip = nic.path("ipv4").asText();
            if (nic.path("physicalUp").asBoolean() && !nic.path("gateway").asText().isBlank()
                    && !ip.startsWith("169.254.") && !ip.startsWith("127.")) { result.add(nic); }
        }
        return result;
    }

    static int laptopNumber(String value) {
        if (value.isBlank()) { return 0; }
        if (!value.matches("[1-6]")) { throw new IllegalArgumentException("lan.laptop must be 1..6, or absent (UNASSIGNED)"); }
        return Integer.parseInt(value);
    }

    @Test
    void d23TemplatesHaveOneConsistentFiveVoterDirectoryAndSeparateDatabases() throws Exception {
        String directory = null;
        Set<String> databases = new HashSet<>();
        for (int i = 1; i <= 5; i++) {
            Path file = repository().resolve("configs/lan/node-" + i + ".properties");
            NodeConfig config = NodeConfig.load(file.toString());
            assertEquals("node-" + i, config.nodeId());
            assertEquals(9100, config.clientPort());
            assertEquals(9200, config.raftPort());
            assertEquals("railway_node" + i, config.dbConfig().dbName());
            assertTrue(databases.add(config.dbConfig().dbName()));
            Properties properties = new Properties();
            try (Reader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) { properties.load(reader); }
            String peers = properties.getProperty("node.peers");
            if (directory == null) { directory = peers; }
            assertEquals(directory, peers, "All nodes need the same membership/address map");
            Map<String, InetSocketAddress> parsed = ElectionRuntime.parsePeers(peers);
            assertEquals(VOTERS, parsed.keySet());
            for (InetSocketAddress peer : parsed.values()) { assertEquals(9200, peer.getPort()); }
            String ownHost = parsed.get(config.nodeId()).getHostString();
            assertEquals(ownHost + ":9100", properties.getProperty("node.advertise.client"));
            assertEquals(ownHost + ":9200", properties.getProperty("node.advertise.peer"));
        }
        System.out.println("TV6-D24 CONFIG_PREFLIGHT=PASS; template syntax only; PHYSICAL_LAN=NOT_RUN");
    }

    @Test
    void sixUnmeasuredSlotsNeverBecomeMeasuredOrSixVoters() {
        ArrayNode pending = slots();
        assertEquals(6, pending.size());
        int voters = 0;
        for (JsonNode slot : pending) {
            if (slot.path("raftVoter").asBoolean()) { voters++; }
            assertEquals("NOT_RUN", slot.path("status").asText());
            assertEquals("NOT_RUN", slot.path("ipv4").asText());
        }
        assertEquals(5, voters);
        assertFalse(pending.get(5).path("raftVoter").asBoolean());
        assertEquals("NONE", pending.get(5).path("nodeId").asText());
    }

    @Test
    void networkChoiceExcludesVirtualAndDisconnectedInterfacesAndDoesNotGuess() throws Exception {
        JsonNode sample = JSON.readTree("""
                {"network":{"data":[
                {"ipv4":"192.168.10.1","physicalUp":false,"gateway":""},
                {"ipv4":"169.254.1.2","physicalUp":true,"gateway":"192.168.1.1"},
                {"ipv4":"192.168.1.50","physicalUp":true,"gateway":"192.168.1.1","prefixLength":24},
                {"ipv4":"10.0.0.2","physicalUp":true,"gateway":"10.0.0.1","prefixLength":24}]}}
                """);
        assertEquals(2, candidates(sample).size(), "Ambiguous physical NICs must remain a candidate list");
        assertEquals("255.255.255.0", mask(24));
        assertEquals("0.0.0.0", mask(0));
        assertEquals("255.255.255.255", mask(32));
        assertThrows(IllegalArgumentException.class, () -> mask(33));
        assertEquals(0, laptopNumber(""));
        assertEquals(6, laptopNumber("6"));
        assertThrows(IllegalArgumentException.class, () -> laptopNumber("7"));
    }

    private static List<String> fixture(String mode) {
        String java = Path.of(System.getProperty("java.home"), "bin",
                System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java").toString();
        return List.of(java, "-cp", System.getProperty("java.class.path"), ProcessFixture.class.getName(), mode);
    }

    public static class ProcessFixture {
        public static void main(String[] args) throws Exception {
            System.out.println("LOCAL_PROCESS_FIXTURE_ONLY");
            if (args[0].equals("timeout")) { Thread.sleep(30_000); }
            System.exit(7);
        }
    }

    @Test
    @Timeout(10)
    void commandFailurePreservesExitAndCannotBecomePass(@TempDir Path temporaryDirectory) throws Exception {
        CommandResult result = execute(fixture("failure"), Duration.ofSeconds(5), temporaryDirectory);
        assertEquals(7, result.exitCode());
        assertTrue(result.output().contains("LOCAL_PROCESS_FIXTURE_ONLY"));
        assertEquals("BLOCKED", result.status());
    }

    @Test
    @Timeout(10)
    void commandDeadlineCannotBecomePass(@TempDir Path temporaryDirectory) throws Exception {
        CommandResult result = execute(fixture("timeout"), Duration.ofMillis(300), temporaryDirectory);
        assertTrue(result.timedOut());
        assertEquals("BLOCKED", result.status());
    }

    @Test
    void missingToolIsReportedAsBlocked(@TempDir Path temporaryDirectory) throws Exception {
        CommandResult result = execute(List.of(temporaryDirectory.resolve("absent-docker-tool").toString()),
                COMMAND_DEADLINE, temporaryDirectory);
        assertEquals(-1, result.exitCode());
        assertEquals("BLOCKED", result.status());
        assertFalse(result.output().isBlank());
    }

    @Test
    @Timeout(140)
    @EnabledIfSystemProperty(named = "lan.inventory.local", matches = "true")
    void collectOnlyThisWindowsLaptopWithoutClaimingLanAcceptance(@TempDir Path temporaryDirectory) throws Exception {
        int laptop = laptopNumber(System.getProperty("lan.laptop", ""));
        ObjectNode report = JSON.createObjectNode();
        report.put("task", "TV6-D24").put("mode", "LOCAL_READ_ONLY_INVENTORY");
        report.put("capturedAt", Instant.now().toString()).put("laptopAssignment", laptop == 0 ? "UNASSIGNED" : "Laptop-" + laptop);
        report.put("physicalLan", "NOT_RUN").put("remoteLaptops", "NOT_RUN");
        report.put("note", "JUnit PASS verifies collection/reporting only, not firewall reachability or cluster readiness.");
        ArrayNode pending = slots();
        report.set("laptops", pending);
        ArrayNode commands = report.putArray("commands");
        if (!System.getProperty("os.name").startsWith("Windows")) {
            report.put("inventoryStatus", "BLOCKED").put("reason", "Windows collector; run on each actual Windows laptop.");
            System.out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(report));
            return;
        }
        CommandResult windows = execute(List.of("powershell.exe", "-NoProfile", "-NonInteractive", "-Command", WINDOWS_INVENTORY),
                COMMAND_DEADLINE, temporaryDirectory);
        commands.add(windows.json());
        JsonNode observed = JSON.createObjectNode();
        if (windows.status().equals("PASS")) { observed = JSON.readTree(windows.output().strip()); }
        report.set("localObservation", observed);
        ArrayNode addresses = report.putArray("physicalAddressCandidates");
        for (JsonNode nic : candidates(observed)) {
            ObjectNode address = nic.deepCopy();
            address.put("mask", mask(nic.path("prefixLength").asInt()));
            addresses.add(address);
        }
        // Never collect full docker inspect/config/environment, which may expose DB secrets.
        CommandResult client = execute(List.of("docker", "--version"), COMMAND_DEADLINE, temporaryDirectory);
        CommandResult compose = execute(List.of("docker", "compose", "version"), COMMAND_DEADLINE, temporaryDirectory);
        CommandResult server = execute(List.of("docker", "version", "--format", "{{json .Server}}"), COMMAND_DEADLINE, temporaryDirectory);
        CommandResult images = execute(List.of("docker", "image", "ls", "--format", "{{.Repository}}:{{.Tag}} {{.ID}}"),
                COMMAND_DEADLINE, temporaryDirectory);
        for (CommandResult command : List.of(client, compose, server, images)) { commands.add(command.json()); }
        report.put("dockerCli", client.status()).put("dockerServer", server.status());
        report.put("firewallPortReachability", "NOT_RUN");
        report.put("offlineImageExport", server.status().equals("PASS") ? "NOT_RUN" : "BLOCKED");
        report.put("inventoryStatus", "BLOCKED"); // Still missing five other physical observations.
        report.put("reason", "Only this machine was measured; no LAN cluster or complete six-laptop inventory is certified.");
        if (laptop > 0) {
            ObjectNode slot = (ObjectNode) pending.get(laptop - 1);
            slot.put("status", "BLOCKED").put("hostname", observed.path("hostname").asText("BLOCKED"));
            slot.put("firewall", observed.path("firewallPortRules").path("status").asText("BLOCKED"));
            slot.put("docker", server.status());
            if (addresses.size() == 1) {
                slot.put("ipv4", addresses.get(0).path("ipv4").asText()).put("mask", addresses.get(0).path("mask").asText());
            } else { slot.put("ipv4", "BLOCKED").put("mask", "BLOCKED"); }
            slot.put("reason", "Local observation only; port reachability and deployment NOT_RUN; see localObservation.");
        }
        System.out.println("TV6-D24 LOCAL_INVENTORY_BEGIN");
        System.out.println(JSON.writerWithDefaultPrettyPrinter().writeValueAsString(report));
        System.out.println("TV6-D24 LOCAL_INVENTORY_END; PHYSICAL_LAN=NOT_RUN; AC01-AC10=NOT_RUN");
        // Actual collector failure is not hidden by a successful reporting test.
        assertEquals("PASS", windows.status(), "Local OS collector failed; see command evidence");
        assertFalse(observed.path("hostname").asText().isBlank());
    }

    @Test
    @Timeout(900)
    @EnabledIfSystemProperty(named = "acceptance.run", matches = "true")
    void d27RunEachRealAcceptanceCaseAndPersistResultsBeforeFailing(@TempDir Path temporaryDirectory) throws Exception {
        ReleaseAcceptance release = new ReleaseAcceptance(temporaryDirectory);
        release.run();
        assertTrue(release.results.stream().allMatch(r -> r.status.equals("PASS")),
                "Acceptance has FAIL/BLOCKED cases; see " + release.csv);
    }

    @Test
    void d27CsvRetainsMultilineEvidenceAndDoesNotTurnBlockedIntoPass() {
        assertEquals("\"a,\"\"b\"\"\nc\"", ReleaseAcceptance.quote("a,\"b\"\nc"));
        assertEquals("BLOCKED", ReleaseAcceptance.classify(new ReleaseAcceptance.BlockedCase("No isolated cluster")));
        assertEquals("FAIL", ReleaseAcceptance.classify(new AssertionError("two active tickets")));
        assertEquals("KHONG_DAT", ReleaseAcceptance.acceptance("BLOCKED"));
        assertEquals("DAT", ReleaseAcceptance.acceptance("PASS"));
    }

    /** D27 has no fixture-success path: all successful cases use real TCP + SQL. */
    static final class ReleaseAcceptance {
        static final String HEADER = "run_id,phase,baseline_sha,candidate_pr,harness_sha,environment,project,started_at_utc,finished_at_utc,test_id,input,expected,actual,status,nghiem_thu,priority,owner,issue_id,evidence,exit_code,retest_of";
        static final List<Integer> ALL = List.of(1,2,3,4,5);
        final Path temporary;
        final Path csv = Path.of(System.getProperty("acceptance.csv", "target/acceptance-results.csv")).toAbsolutePath();
        final String candidate = System.getProperty("acceptance.candidate", "");
        final String phase = System.getProperty("acceptance.phase", "BASELINE");
        final String pr = System.getProperty("acceptance.pr", "NOT_PROVIDED");
        final String runId;
        final String project;
        final List<ResultRow> results = new ArrayList<>();
        final List<String> trace = java.util.Collections.synchronizedList(new ArrayList<>());
        final Map<Integer,Integer> ports = new java.util.HashMap<>();
        final Map<Integer,String> ips = new java.util.HashMap<>();
        final Set<Integer> stopped = new HashSet<>();
        final Set<Integer> partitioned = new HashSet<>();
        final Set<Integer> minority = new HashSet<>();
        final Map<String,Long> known = new java.util.LinkedHashMap<>();
        final Map<Integer,String> statusSignatures = new java.util.HashMap<>();
        long statusSamples;
        final int deadline = Integer.getInteger("acceptance.waitSeconds", 30);
        String harnessHash = "UNAVAILABLE", imageId = "UNAVAILABLE", input = "", setupEvidence = "";
        boolean created;
        ReleaseAcceptance(Path temporary) { this(temporary,java.util.UUID.randomUUID().toString()); }
        ReleaseAcceptance(Path temporary,String batch) {
            this.temporary=temporary; this.runId=batch;
            this.project="tv6-d27-"+java.util.UUID.randomUUID().toString().substring(0,8);
        }
        static class BlockedCase extends Exception { BlockedCase(String message) { super(message); } }
        record ResultRow(String id, Instant start, Instant end, String input, String expected, String actual,
                         String status, String owner, String issue, String evidence) { }
        @FunctionalInterface interface Checked { void run() throws Exception; }
        static String classify(Throwable failure) { return failure instanceof BlockedCase ? "BLOCKED" : "FAIL"; }
        static String acceptance(String status) { return status.equals("PASS") ? "DAT" : "KHONG_DAT"; }
        static String quote(String value) { return "\"" + value.replace("\"", "\"\"") + "\""; }
        static String sha(byte[] bytes) throws Exception {
            return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        }

        String command(List<String> arguments, int seconds) throws Exception {
            CommandResult result = execute(arguments, Duration.ofSeconds(seconds), temporary);
            String output = result.output();
            trace.add("COMMAND=" + arguments + " exit=" + result.exitCode() + " timeout=" + result.timedOut()
                    + " output=" + (output.length() > 20000 ? output.substring(0,20000) + " [console truncated at 20000 characters]" : output));
            if (!result.status().equals("PASS")) { throw new IOException("Command failed: " + arguments.subList(0, Math.min(5,arguments.size()))
                    + " exit=" + result.exitCode() + " timeout=" + result.timedOut() + " " + output.substring(0,Math.min(2500,output.length()))); }
            return output.strip();
        }
        String docker(String... args) throws Exception {
            List<String> command = new ArrayList<>(List.of("docker")); command.addAll(List.of(args));
            return command(command, 45);
        }
        String compose(String... args) throws Exception {
            List<String> command = new ArrayList<>(List.of("docker","compose","--env-file",temporary.resolve("empty.env").toString(),
                    "-p",project,"-f",temporary.resolve("compose.json").toString()));
            command.addAll(List.of(args)); return command(command, 120);
        }
        String container(int n) throws Exception { return compose("ps","--all","--quiet","node-"+n); }
        void setup() throws Exception {
            String head = command(List.of("git","-C",repository().toString(),"rev-parse","HEAD"),10);
            if (!candidate.matches("[0-9a-f]{40}") || !candidate.equals(head)) { throw new BlockedCase("Frozen acceptance.candidate must match checkout HEAD; actual="+head); }
            harnessHash=sha(Files.readAllBytes(repository().resolve("integration-tests/src/test/java/vn/nhom6/railway/tests/AcceptanceSuiteTest.java")));
            if (!List.of("BASELINE","RETEST").contains(phase)) { throw new BlockedCase("Unknown phase"); }
            String image = System.getProperty("acceptance.image", "");
            if (image.isBlank()) { throw new BlockedCase("acceptance.image must identify the frozen candidate image"); }
            docker("version","--format","{{.Server.Version}}");
            imageId=docker("image","inspect","--format","{{.Id}}",image);
            JsonNode labels=JSON.readTree(docker("image","inspect","--format","{{json .Config.Labels}}",image));
            if (!candidate.equals(labels.path("org.opencontainers.image.revision").asText())) { throw new BlockedCase("Image revision does not match candidate"); }
            String pgImage=docker("image","inspect","--format","{{.Id}}","postgres:16-alpine");
            Files.writeString(temporary.resolve("empty.env"), "");
            ObjectNode configuration=JSON.createObjectNode(); ObjectNode services=configuration.putObject("services");
            ObjectNode networks=configuration.putObject("networks"); networks.putObject("peers");
            ObjectNode volumes=configuration.putObject("volumes");
            String password=java.util.UUID.randomUUID().toString(); // TEMP Compose only; never logged.
            String peers=ALL.stream().map(n -> "node-"+n+"@node-"+n+":9200").collect(java.util.stream.Collectors.joining(","));
            for (int n:ALL) {
                networks.putObject("db-"+n).put("internal",true); volumes.putObject("pgdata-"+n);
                ObjectNode pg=services.putObject("pg-"+n); pg.put("image",pgImage).put("pull_policy","never");
                pg.putObject("environment").put("POSTGRES_DB","railway_node"+n).put("POSTGRES_USER","railway_test").put("POSTGRES_PASSWORD",password);
                pg.putArray("networks").add("db-"+n);
                pg.putArray("volumes").addObject().put("type","volume").put("source","pgdata-"+n).put("target","/var/lib/postgresql/data");
                ((ArrayNode)pg.get("volumes")).addObject().put("type","bind").put("source",repository().resolve("database/migration").toString())
                        .put("target","/docker-entrypoint-initdb.d").put("read_only",true);
                ObjectNode health=pg.putObject("healthcheck"); health.putArray("test").add("CMD-SHELL").add("pg_isready -h 127.0.0.1 -U railway_test -d railway_node"+n);
                health.put("interval","1s").put("timeout","3s").put("retries",45);
                ObjectNode node=services.putObject("node-"+n); node.put("image",imageId).put("pull_policy","never");
                node.putArray("entrypoint").add("java").add("-cp").add("/app/backend-node.jar:/app/lib/*").add("vn.nhom6.railway.node.NodeMain");
                ObjectNode env=node.putObject("environment"); env.put("NODE_ID","node-"+n).put("NODE_CLIENT_BIND","0.0.0.0:9100").put("NODE_PEER_BIND","0.0.0.0:9200")
                        .put("NODE_PEERS",peers).put("DB_HOST","pg-"+n).put("DB_PORT","5432").put("DB_NAME","railway_node"+n)
                        .put("DB_USER","railway_test").put("DB_PASSWORD",password).put("RAFT_ELECTION_TIMEOUT_MIN_MS","700")
                        .put("RAFT_ELECTION_TIMEOUT_MAX_MS","1400").put("RAFT_HEARTBEAT_INTERVAL_MS","150");
                node.putArray("cap_add").add("NET_ADMIN"); // Test container namespace only, never host firewall.
                ObjectNode net=node.putObject("networks"); net.putObject("peers").putArray("aliases").add("node-"+n); net.putObject("db-"+n);
                node.putArray("ports").addObject().put("target",9100).put("published","0").put("host_ip","127.0.0.1").put("protocol","tcp");
                node.putObject("depends_on").putObject("pg-"+n).put("condition","service_healthy");
            }
            Files.writeString(temporary.resolve("compose.json"),configuration.toString());
            created=true; compose("up","-d","--wait","--wait-timeout","75");
            for (int n:ALL) {
                String binding=compose("port","node-"+n,"9100"); ports.put(n,Integer.parseInt(binding.substring(binding.lastIndexOf(':')+1)));
                JsonNode nets=JSON.readTree(docker("inspect","--format","{{json .NetworkSettings.Networks}}",container(n)));
                ips.put(n,nets.path(project+"_peers").path("IPAddress").asText());
                if (ips.get(n).isBlank()) { throw new BlockedCase("Missing peer network IP"); }
                compose("exec","-T","node-"+n,"iptables","--version");
            }
            leader(ALL); sync(ALL,0); setupEvidence=String.join("\n",trace); trace.clear();
        }

        JsonNode rpc(int node, String type, ObjectNode payload) throws Exception {
            String mid=java.util.UUID.randomUUID().toString();
            ObjectNode message=JSON.createObjectNode(); message.put("protocolVersion",1).put("messageId",mid).putNull("correlationId")
                    .put("type",type).put("senderId","client-tv6-d27").put("sentAt",Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS).toString());
            message.set("payload",payload);
            JsonNode reply;
            try (java.net.Socket socket=new java.net.Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1",ports.get(node)),2000); socket.setSoTimeout(5000);
                var out=new java.io.DataOutputStream(socket.getOutputStream()); byte[] body=JSON.writeValueAsBytes(message);
                out.writeInt(body.length); out.write(body); out.flush();
                reply=receive(socket);
            }
            if (type.equals("NODE_STATUS")) {
                statusSamples++;
                ObjectNode signature=JSON.createObjectNode();
                for (String field:List.of("nodeId","role","term","lastLogIndex","commitIndex","lastApplied","storageHealthy")) { signature.set(field,reply.path("payload").path(field)); }
                if (!signature.toString().equals(statusSignatures.put(node,signature.toString()))) { trace.add("TCP_REAL_STATUS_CHANGE node="+node+" request="+message+" response="+reply); }
            } else { trace.add("TCP_REAL node="+node+" request="+message+" response="+reply); }
            assertEquals(mid,reply.path("correlationId").asText()); assertEquals(1,reply.path("protocolVersion").asInt());
            assertEquals("node-"+node,reply.path("senderId").asText()); return reply;
        }
        static JsonNode receive(java.net.Socket socket) throws Exception {
            var stream=new java.io.DataInputStream(socket.getInputStream()); int size=stream.readInt();
            if (size<1 || size>1048576) { throw new IOException("Invalid frame size"); }
            byte[] bytes=new byte[size]; stream.readFully(bytes); return JSON.readTree(bytes);
        }
        List<JsonNode> statuses(List<Integer> active) throws Exception {
            List<JsonNode> rows=new ArrayList<>();
            for (int n:active) {
                JsonNode response=rpc(n,"NODE_STATUS",JSON.createObjectNode()); assertEquals("NODE_STATUS_RESPONSE",response.path("type").asText());
                JsonNode p=response.path("payload"); assertEquals("node-"+n,p.path("nodeId").asText()); assertTrue(p.path("storageHealthy").asBoolean());
                for (String field:List.of("term","lastLogIndex","commitIndex","lastApplied")) { assertTrue(p.path(field).isIntegralNumber(),field); assertTrue(p.path(field).asLong()>=0); }
                assertTrue(p.path("lastApplied").asLong()<=p.path("commitIndex").asLong()); assertTrue(p.path("commitIndex").asLong()<=p.path("lastLogIndex").asLong()); rows.add(p);
            }
            return rows;
        }
        int leader(List<Integer> active) throws Exception {
            long end=System.nanoTime()+Duration.ofSeconds(deadline).toNanos(); String previous=""; int stable=0;
            while (System.nanoTime()<end) {
                try {
                    List<JsonNode> rows=statuses(active); List<JsonNode> leaders=rows.stream().filter(r -> r.path("role").asText().equals("LEADER")).toList();
                    if (leaders.size()==1 && rows.stream().map(r -> r.path("term").asLong()).distinct().count()==1) {
                        String key=leaders.get(0).path("nodeId").asText()+"@"+leaders.get(0).path("term").asLong();
                        stable=previous.equals(key)?stable+1:1; previous=key;
                        if (stable>=3) { return Integer.parseInt(leaders.get(0).path("nodeId").asText().substring(5)); }
                    } else { stable=0; }
                } catch (Exception unavailable) { trace.add("WAIT_LEADER "+unavailable); stable=0; }
                Thread.sleep(250);
            }
            throw new AssertionError("No stable Leader in "+active+" within "+deadline+" seconds");
        }
        ObjectNode bookInput(String seat) {
            ObjectNode payload=JSON.createObjectNode().put("requestId",java.util.UUID.randomUUID().toString()).put("tripId","SE-001").put("seatId",seat).put("passengerName","Khach TV6 D27");
            input += " BOOK="+payload; return payload;
        }
        JsonNode applied(int node,ObjectNode payload) throws Exception {
            JsonNode reply=rpc(node,"BOOK_TICKET",payload);
            if (reply.path("type").asText().equals("BOOK_TICKET_RESPONSE") && !reply.path("payload").path("outcome").asText().equals("UNKNOWN")) { return reply.path("payload"); }
            JsonNode lookup=rpc(leader(ALL),"GET_REQUEST_RESULT",JSON.createObjectNode().put("requestId",payload.path("requestId").asText()));
            assertEquals("GET_REQUEST_RESULT_RESPONSE",lookup.path("type").asText());
            String state=lookup.path("payload").path("state").asText();
            if (state.equals("APPLIED_SUCCESS") || state.equals("APPLIED_REJECTED")) {
                ObjectNode converted=lookup.path("payload").deepCopy(); converted.put("outcome",state.equals("APPLIED_SUCCESS")?"CONFIRMED":"REJECTED"); return converted;
            }
            throw new AssertionError("UNKNOWN unresolved for same requestId: "+lookup);
        }
        long confirm(List<Integer> active,ObjectNode payload) throws Exception {
            int node=leader(active); JsonNode response=rpc(node,"BOOK_TICKET",payload);
            assertEquals("BOOK_TICKET_RESPONSE",response.path("type").asText()); JsonNode result=response.path("payload");
            assertEquals(payload.path("requestId").asText(),result.path("requestId").asText()); assertEquals("CONFIRMED",result.path("outcome").asText());
            long index=result.path("appliedLogIndex").asLong(); assertTrue(index>0); assertFalse(result.path("ticketId").asText().isBlank());
            known.put(payload.path("requestId").asText(),index);
            for (JsonNode row:sync(active,index)) {
                int requests=0, tickets=0, entries=0;
                for (JsonNode stored:row.path("requests")) {
                    if (stored.path("request_id").asText().equals(payload.path("requestId").asText())) {
                        requests++; assertEquals("APPLIED_SUCCESS",stored.path("state").asText());
                        assertEquals(index,stored.path("applied_log_index").asLong()); assertEquals(result.path("ticketId").asText(),stored.path("ticket_id").asText());
                    }
                }
                for (JsonNode ticket:row.path("tickets")) {
                    if (ticket.path("ticket_id").asText().equals(result.path("ticketId").asText())) {
                        tickets++; assertEquals(payload.path("seatId").asText(),ticket.path("seat_id").asText()); assertEquals("ACTIVE",ticket.path("status").asText());
                    }
                }
                for (JsonNode entry:row.path("raft")) {
                    if (entry.path("log_index").asLong()==index) {
                        entries++; assertEquals("BOOK_TICKET",entry.path("command_type").asText());
                        assertEquals(payload.path("requestId").asText(),entry.path("command_json").path("requestId").asText());
                    }
                }
                assertEquals(1,requests); assertEquals(1,tickets); assertEquals(1,entries);
            }
            return index;
        }
        JsonNode sql(int n) throws Exception {
            String query="BEGIN TRANSACTION READ ONLY; SELECT json_build_object('lastApplied',(SELECT last_applied FROM raft_apply_progress WHERE singleton=1),"
                    +"'seats',(SELECT json_agg(s ORDER BY seat_id) FROM seats s),"
                    +"'tickets',COALESCE((SELECT json_agg(t ORDER BY ticket_id) FROM tickets t),'[]'::json),"
                    +"'requests',COALESCE((SELECT json_agg(r ORDER BY request_id) FROM request_results r),'[]'::json),"
                    +"'events',COALESCE((SELECT json_agg(e ORDER BY log_index) FROM business_events e),'[]'::json),"
                    +"'raft',COALESCE((SELECT json_agg(l ORDER BY log_index) FROM raft_log l WHERE log_index <= (SELECT last_applied FROM raft_apply_progress WHERE singleton=1)),'[]'::json)); COMMIT;";
            String raw=compose("exec","-T","pg-"+n,"psql","-X","-qAt","-v","ON_ERROR_STOP=1","-U","railway_test","-d","railway_node"+n,"-c",query);
            // PostgreSQL json_agg(row) may insert newlines inside one JSON value.
            // -qAt suppresses transaction tags; parse the entire value, never its first line.
            return JSON.readTree(raw);
        }
        List<JsonNode> sync(List<Integer> active,long floor) throws Exception {
            long end=System.nanoTime()+Duration.ofSeconds(deadline).toNanos();
            while (System.nanoTime()<end) {
                List<JsonNode> snapshots=new ArrayList<>(); for (int n:active) { snapshots.add(sql(n)); }
                boolean ready=snapshots.stream().allMatch(s -> s.path("lastApplied").asLong()>=floor)
                        && snapshots.stream().map(JsonNode::toString).distinct().count()==1;
                if (ready) {
                    for (JsonNode row:snapshots) {
                        assertEquals(10,row.path("seats").size()); Set<String> seats=new HashSet<>();
                        for (JsonNode ticket:row.path("tickets")) { if (ticket.path("status").asText().equals("ACTIVE")) { assertTrue(seats.add(ticket.path("seat_id").asText()),"Duplicate ACTIVE ticket"); } }
                        for (JsonNode result:row.path("requests")) { assertTrue(result.path("applied_log_index").asLong()<=row.path("lastApplied").asLong()); }
                    }
                    List<JsonNode> status=statuses(active);
                    for (int i=0;i<status.size();i++) { assertTrue(status.get(i).path("commitIndex").asLong()>=snapshots.get(i).path("lastApplied").asLong()); }
                    return snapshots;
                }
                Thread.sleep(300);
            }
            throw new AssertionError("Five/active DBs did not converge committed/applied state");
        }
        void stop(int n) throws Exception { stopped.add(n); compose("stop","--timeout","1","node-"+n); }
        void start(int n) throws Exception {
            compose("start","node-"+n);
            // Docker published=0 may allocate a DIFFERENT host port after start.
            // Refresh discovery before probing; a stale test port is not a Raft failure.
            String binding=compose("port","node-"+n,"9100");
            int refreshed=Integer.parseInt(binding.substring(binding.lastIndexOf(':')+1));
            Integer old=ports.put(n,refreshed);
            JsonNode networks=JSON.readTree(docker("inspect","--format","{{json .NetworkSettings.Networks}}",container(n)));
            ips.put(n,networks.path(project+"_peers").path("IPAddress").asText());
            trace.add("ENDPOINT_REFRESH node="+n+" previousPort="+old+" currentPort="+refreshed+" peerIP="+ips.get(n));
            stopped.remove(n);
        }
        void restore() throws Exception {
            List<Exception> errors=new ArrayList<>();
            for (int n:new HashSet<>(partitioned)) {
                try { compose("exec","-T","node-"+n,"iptables","-D","OUTPUT","-j","TV6D27"); compose("exec","-T","node-"+n,"iptables","-F","TV6D27"); compose("exec","-T","node-"+n,"iptables","-X","TV6D27"); partitioned.remove(n); }
                catch (Exception failed) { errors.add(failed); }
            }
            for (int n:new HashSet<>(stopped)) { try { start(n); } catch (Exception failed) { errors.add(failed); } }
            if (!errors.isEmpty()) { throw new IOException("Recovery failed: "+errors); }
        }
        void partition() throws Exception {
            for (int from:ALL) {
                compose("exec","-T","node-"+from,"iptables","-N","TV6D27");
                compose("exec","-T","node-"+from,"iptables","-I","OUTPUT","1","-j","TV6D27"); partitioned.add(from);
                for (int to:ALL) { if (minority.contains(from)!=minority.contains(to)) {
                    for (String port:List.of("--dport","--sport")) { compose("exec","-T","node-"+from,"iptables","-A","TV6D27","-p","tcp","-d",ips.get(to),port,"9200","-j","REJECT"); }
                } }
            }
            int blocked=0;
            for (int from:ALL) { for (int to:ALL) { if (from!=to) {
                List<String> probe=List.of("docker","exec",container(from),"nc","-z","-w","1",ips.get(to),"9200");
                CommandResult result=execute(probe,Duration.ofSeconds(5),temporary);
                int expected=minority.contains(from)!=minority.contains(to)?1:0;
                trace.add("REAL_PARTITION_PROBE "+from+">"+to+" exit="+result.exitCode()+" expected="+expected);
                if (result.exitCode()!=expected) { throw new BlockedCase("Fault injector did not produce exact transport partition"); }
                blocked+=expected;
            } } }
            assertEquals(12,blocked); statuses(ALL);
        }
        void minorityRequest(List<Integer> active,ObjectNode payload) throws Exception {
            List<JsonNode> before=statuses(active); JsonNode reply=rpc(active.get(0),"BOOK_TICKET",payload);
            assertNotEquals("CONFIRMED",reply.path("payload").path("outcome").asText());
            if (reply.path("type").asText().equals("ERROR_RESPONSE")) {
                assertTrue(List.of("NO_QUORUM","NOT_LEADER","TIMEOUT_UNKNOWN").contains(reply.path("payload").path("errorCode").asText()));
            } else { assertEquals("UNKNOWN",reply.path("payload").path("outcome").asText()); }
            for (int sample=0;sample<3;sample++) {
                Thread.sleep(400); List<JsonNode> after=statuses(active);
                for (int i=0;i<before.size();i++) { assertEquals(before.get(i).path("commitIndex"),after.get(i).path("commitIndex"),"Minority committed a new entry"); }
                for (int n:ALL) { for (JsonNode row:sql(n).path("requests")) { assertNotEquals(payload.path("requestId").asText(),row.path("request_id").asText()); } }
            }
            trace.add("MINORITY_WINDOW_END; pending request may legitimately apply after restoring quorum");
        }
        JsonNode loseResponse(int node,ObjectNode payload) throws Exception {
            try (java.net.ServerSocket proxy=new java.net.ServerSocket(0,1,java.net.InetAddress.getLoopbackAddress())) {
                var pool=java.util.concurrent.Executors.newSingleThreadExecutor();
                try {
                    var observation=pool.submit(() -> {
                        try (java.net.Socket client=proxy.accept(); java.net.Socket server=new java.net.Socket("127.0.0.1",ports.get(node))) {
                            client.setSoTimeout(5000); server.setSoTimeout(5000); JsonNode request=receive(client);
                            byte[] bytes=JSON.writeValueAsBytes(request); var stream=new java.io.DataOutputStream(server.getOutputStream()); stream.writeInt(bytes.length); stream.write(bytes); stream.flush();
                            JsonNode response=receive(server); // Deliberately consume full real reply, then close client without forwarding.
                            return response;
                        }
                    });
                    try (java.net.Socket client=new java.net.Socket("127.0.0.1",proxy.getLocalPort())) {
                        client.setSoTimeout(6000); ObjectNode request=JSON.createObjectNode().put("protocolVersion",1).put("messageId",java.util.UUID.randomUUID().toString())
                                .putNull("correlationId").put("type","BOOK_TICKET").put("senderId","client-d27-lost-response")
                                .put("sentAt",Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MILLIS).toString()); request.set("payload",payload);
                        var stream=new java.io.DataOutputStream(client.getOutputStream()); byte[] bytes=JSON.writeValueAsBytes(request); stream.writeInt(bytes.length); stream.write(bytes); stream.flush();
                        assertThrows(java.io.EOFException.class,() -> receive(client)); trace.add("CLIENT_OUTCOME=UNKNOWN (real response dropped), requestId="+payload.path("requestId"));
                    }
                    JsonNode observed=observation.get(7,TimeUnit.SECONDS); trace.add("PROXY_OBSERVED_REAL_REPLY_NOT_DELIVERED_TO_CLIENT="+observed);
                    assertEquals("CONFIRMED",observed.path("payload").path("outcome").asText()); return observed.path("payload");
                } finally { pool.shutdownNow(); }
            }
        }

        void perform(String id) throws Exception {
            switch (id) {
                case "AC01" -> {
                    JsonNode reply=rpc(leader(ALL),"GET_SEATS",JSON.createObjectNode().put("tripId","SE-001"));
                    assertEquals("GET_SEATS_RESPONSE",reply.path("type").asText()); Set<String> actual=new HashSet<>();
                    for (JsonNode seat:reply.path("payload").path("seats")) { assertTrue(actual.add(seat.path("seatId").asText())); assertEquals("AVAILABLE",seat.path("status").asText()); }
                    assertEquals(new HashSet<>(java.util.stream.IntStream.rangeClosed(1,10).mapToObj(n -> String.format("G%02d",n)).toList()),actual);
                    sync(ALL,reply.path("payload").path("readIndex").asLong());
                }
                case "AC02" -> confirm(ALL,bookInput("G01"));
                case "AC03" -> {
                    int selected=leader(ALL); var pool=java.util.concurrent.Executors.newFixedThreadPool(6);
                    var latch=new java.util.concurrent.CountDownLatch(1); List<java.util.concurrent.Future<JsonNode>> futures=new ArrayList<>();
                    List<ObjectNode> requests=new ArrayList<>(); for (int n=0;n<6;n++) { requests.add(bookInput("G05")); }
                    try {
                        for (ObjectNode payload:requests) { futures.add(pool.submit(() -> { latch.await(); return applied(selected,payload); })); }
                        latch.countDown(); int winners=0; long maximum=0;
                        for (var future:futures) { JsonNode r=future.get(15,TimeUnit.SECONDS); if (r.path("outcome").asText().equals("CONFIRMED")) { winners++; } else { assertEquals("REJECTED",r.path("outcome").asText()); assertEquals("SEAT_ALREADY_BOOKED",r.path("reasonCode").asText()); } maximum=Math.max(maximum,r.path("appliedLogIndex").asLong()); }
                        assertEquals(1,winners); List<JsonNode> rows=sync(ALL,maximum);
                        for (JsonNode row:rows) {
                            int found=0, success=0, rejected=0;
                            for (JsonNode r:row.path("requests")) {
                                if (requests.stream().anyMatch(p -> p.path("requestId").asText().equals(r.path("request_id").asText()))) {
                                    found++; assertTrue(r.path("applied_log_index").asLong()>0);
                                    if (r.path("state").asText().equals("APPLIED_SUCCESS")) { success++; }
                                    if (r.path("state").asText().equals("APPLIED_REJECTED") && r.path("reason_code").asText().equals("SEAT_ALREADY_BOOKED")) { rejected++; }
                                }
                            }
                            assertEquals(6,found); assertEquals(1,success); assertEquals(5,rejected);
                        }
                    } finally { pool.shutdownNow(); }
                }
                case "AC05" -> {
                    int current=leader(ALL); List<Integer> followers=ALL.stream().filter(n -> n!=current).toList();
                    stop(followers.get(0)); List<Integer> four=ALL.stream().filter(n -> !stopped.contains(n)).toList(); confirm(four,bookInput("G02"));
                    stop(followers.get(1)); List<Integer> three=ALL.stream().filter(n -> !stopped.contains(n)).toList(); confirm(three,bookInput("G03"));
                }
                case "AC06" -> {
                    int current=leader(ALL); List<Integer> alive=new ArrayList<>(); alive.add(current); alive.add(ALL.stream().filter(n -> n!=current).findFirst().orElseThrow());
                    for (int n:ALL) { if (!alive.contains(n)) { stop(n); } }
                    minorityRequest(alive,bookInput("G04"));
                }
                case "AC07" -> {
                    int old=leader(ALL); ObjectNode pending=bookInput("G06"); JsonNode lost=loseResponse(old,pending); stop(old);
                    List<Integer> four=ALL.stream().filter(n -> n!=old).toList(); int elected=leader(four); assertNotEquals(old,elected);
                    JsonNode lookup=rpc(elected,"GET_REQUEST_RESULT",JSON.createObjectNode().put("requestId",pending.path("requestId").asText()));
                    assertEquals("APPLIED_SUCCESS",lookup.path("payload").path("state").asText()); assertEquals(lost.path("appliedLogIndex"),lookup.path("payload").path("appliedLogIndex"));
                    confirm(four,bookInput("G07"));
                }
                case "AC08" -> {
                    int current=leader(ALL); int follower=ALL.stream().filter(n -> n!=current).findFirst().orElseThrow(); stop(follower);
                    long index=confirm(ALL.stream().filter(n -> n!=follower).toList(),bookInput("G08")); start(follower); leader(ALL); sync(ALL,index);
                }
                case "AC09" -> {
                    int old=leader(ALL); minority.clear(); minority.add(old); minority.add(ALL.stream().filter(n -> n!=old).findFirst().orElseThrow());
                    List<Integer> three=ALL.stream().filter(n -> !minority.contains(n)).toList(); partition();
                    confirm(three,bookInput("G09")); minorityRequest(new ArrayList<>(minority),bookInput("G01"));
                }
                case "AC10" -> {
                    int current=leader(ALL); ObjectNode payload=bookInput("G10"); JsonNode first=loseResponse(current,payload);
                    JsonNode lookup=rpc(current,"GET_REQUEST_RESULT",JSON.createObjectNode().put("requestId",payload.path("requestId").asText()));
                    assertEquals("APPLIED_SUCCESS",lookup.path("payload").path("state").asText());
                    JsonNode retry=applied(current,payload); assertEquals(first.path("ticketId"),retry.path("ticketId")); assertEquals(first.path("appliedLogIndex"),retry.path("appliedLogIndex"));
                    for (JsonNode row:sync(ALL,first.path("appliedLogIndex").asLong())) {
                        assertEquals(1,row.path("tickets").size()); assertEquals(1,row.path("requests").size()); assertEquals(1,row.path("events").size());
                        assertEquals(first.path("appliedLogIndex").asLong(),row.path("requests").get(0).path("applied_log_index").asLong());
                    }
                }
                case "AC04" -> {
                    JsonNode snapshot=sync(ALL,0).get(0);
                    for (JsonNode seat:snapshot.path("seats")) { if (seat.path("status").asText().equals("AVAILABLE")) { confirm(ALL,bookInput(seat.path("seat_id").asText())); } }
                    JsonNode full=sync(ALL,0).get(0); long active=0; for (JsonNode t:full.path("tickets")) { if (t.path("status").asText().equals("ACTIVE")) { active++; } }
                    assertEquals(10,active); JsonNode denied=applied(leader(ALL),bookInput("G01")); assertEquals("REJECTED",denied.path("outcome").asText());
                    assertEquals("SEAT_ALREADY_BOOKED",denied.path("reasonCode").asText());
                    for (JsonNode row:sync(ALL,denied.path("appliedLogIndex").asLong())) { assertEquals(10,row.path("tickets").size()); }
                }
                default -> throw new IllegalArgumentException(id);
            }
        }
        static String expected(String id) {
            return switch (id) {
                case "AC01" -> "GET_SEATS + five real DBs: exactly G01-G10, initially AVAILABLE";
                case "AC02" -> "Fresh BOOK confirmed only with committed/applied SQL and one ACTIVE ticket";
                case "AC03" -> "Six latched distinct requestIds BOOK G05: 1 success, 5 durable rejections, five DBs converge";
                case "AC04" -> "Ten ACTIVE seats then new intent rejected; no eleventh ACTIVE ticket";
                case "AC05" -> "Fresh BOOK succeeds with one follower stopped (4/5) then two stopped (3/5)";
                case "AC06" -> "New request after 3-node stop: no confirm/new commit/result within minority window";
                case "AC07" -> "Real Leader stops with client-unknown request; new Leader lookup same ID, fresh write succeeds";
                case "AC08" -> "Follower offline during fresh write; restart same storage, committed logs/business state catch up";
                case "AC09" -> "Real 3-2 TCP cut (12 blocked/8 open); 5 processes alive; majority writes, minority no commit";
                case "AC10" -> "Real reply lost after apply; lookup/retry same requestId returns same ticket/index, no duplicate effects";
                default -> throw new IllegalArgumentException(id);
            };
        }
        static String owner(String id) {
            return switch (id) { case "AC01" -> "TV2,TV3"; case "AC02","AC03" -> "TV2,TV4"; case "AC04" -> "TV2";
                case "AC05","AC06" -> "TV4,TV5"; case "AC07","AC08" -> "TV2,TV4,TV5"; case "AC09" -> "TV3,TV4,TV5"; default -> "TV1,TV2,TV3"; };
        }
        void one(String id) {
            trace.clear(); statusSignatures.clear(); statusSamples=0; input="trip=SE-001; synthetic passengers; dedicated project="+project;
            Instant start=Instant.now(); Throwable failure=null;
            try {
                try { leader(ALL); sync(ALL,0); } catch (Throwable unavailable) { throw new BlockedCase("Case precondition unavailable: "+unavailable); }
                perform(id);
            } catch (Throwable problem) { failure=problem; }
            finally {
                try { restore(); leader(ALL); sync(ALL,0); } catch (Throwable recovery) { if (failure==null) { failure=recovery; } else { failure.addSuppressed(recovery); } }
                for (int n:ALL) { try { compose("logs","--no-color","--timestamps","--tail","20","node-"+n); } catch (Exception logFailure) { trace.add("LOG_COLLECTION_FAILED "+logFailure); if (failure==null) { failure=logFailure; } } }
            }
            String status=failure==null?"PASS":classify(failure);
            trace.add("NODE_STATUS_SAMPLES="+statusSamples+"; unchanged role/term/index samples deduplicated, state changes retained");
            String actual=failure==null?"Assertions passed with real TCP/Raft/PG; image="+imageId:failure+" suppressed="+java.util.Arrays.toString(failure.getSuppressed());
            results.add(new ResultRow(id,start,Instant.now(),input,expected(id),actual,status,status.equals("BLOCKED")?"TV6 (environment); "+owner(id):owner(id),
                    status.equals("PASS")?"":("D27-"+phase+"-"+id),String.join("\n",trace)));
            System.out.println("D27 "+phase+" "+id+" "+status+" "+actual);
        }
        void writeCsv() throws Exception {
            Files.createDirectories(csv.getParent()); boolean exists=Files.exists(csv) && Files.size(csv)>0;
            if (exists && !Files.readAllLines(csv).get(0).equals(HEADER)) { throw new IOException("Existing CSV schema differs"); }
            StringBuilder body=new StringBuilder(exists?"":HEADER+"\n");
            for (ResultRow row:results) {
                List<String> fields=List.of(runId,phase,candidate,pr,harnessHash,"REAL_DOCKER_5_NODE_NOT_PHYSICAL_LAN",project,row.start.toString(),row.end.toString(),row.id,row.input,row.expected,row.actual,row.status,
                        acceptance(row.status),row.status.equals("PASS")?"NONE":row.status.equals("BLOCKED")?"P1":"P0",row.owner,row.issue,
                        "image="+imageId+"; setup="+setupEvidence+"\n"+row.evidence,row.status.equals("PASS")?"0":row.status.equals("BLOCKED")?"2":"1",System.getProperty("acceptance.retestOf",""));
                body.append(fields.stream().map(ReleaseAcceptance::quote).collect(java.util.stream.Collectors.joining(","))).append('\n');
            }
            Files.writeString(csv,body,StandardCharsets.UTF_8,java.nio.file.StandardOpenOption.CREATE,java.nio.file.StandardOpenOption.APPEND);
        }
        void run() throws Exception {
            Path lockPath=Path.of(System.getProperty("java.io.tmpdir"),"railway-tv6-d27-exclusive.lock");
            try (var channel=java.nio.channels.FileChannel.open(lockPath,java.nio.file.StandardOpenOption.CREATE,java.nio.file.StandardOpenOption.WRITE)) {
                java.nio.channels.FileLock lock=channel.tryLock();
                if (lock==null) { throw new BlockedCase("Dedicated acceptance slot already locked"); }
                try (lock) {
                    for (int number=1;number<=10;number++) {
                        String id=String.format("AC%02d",number);
                        ReleaseAcceptance isolated=new ReleaseAcceptance(Files.createDirectory(temporary.resolve(id)),runId);
                        Instant setupStarted=Instant.now();
                        try { isolated.setup(); isolated.one(id); }
                        catch (Throwable unavailable) {
                            isolated.results.add(new ResultRow(id,setupStarted,Instant.now(),"Setup attempted; business input NOT_SENT",expected(id),"BLOCKED: "+unavailable,
                                    "BLOCKED","TV6 (environment)","D27-ENV-"+phase,String.join("\n",isolated.trace)));
                        } finally {
                            if (isolated.created) {
                                try { isolated.restore(); isolated.compose("down","--timeout","10"); }
                                catch (Exception cleanup) {
                                    for (int i=0;i<isolated.results.size();i++) {
                                        ResultRow r=isolated.results.get(i);
                                        isolated.results.set(i,new ResultRow(r.id,r.start,r.end,r.input,r.expected,r.actual+"; cleanup failed: "+cleanup,
                                                "FAIL","TV6","D27-CLEANUP",r.evidence+"\nCLEANUP_FAILED "+cleanup));
                                    }
                                }
                            }
                            isolated.writeCsv(); // Persist each case even if a later case/process stops.
                            results.addAll(isolated.results);
                        }
                    }
                }
            }
        }
    }
}
