package vn.nhom6.railway.networking;

import vn.nhom6.railway.booking.ConnectionFactory;
import vn.nhom6.railway.booking.BookingRequestHandler;
import vn.nhom6.railway.booking.BookingQueue;
import vn.nhom6.railway.persistence.JdbcBookingRepository;
import vn.nhom6.railway.persistence.JdbcRaftStorage;
import vn.nhom6.railway.persistence.DbStateLoader;
import java.time.Clock;
import java.time.Duration;
import java.util.UUID;
import vn.nhom6.railway.raft.election.RaftElectionComponent;
import vn.nhom6.railway.protocol.dto.MessageEnvelope;
import vn.nhom6.railway.protocol.dto.MessageType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Main application lifecycle entry point for a Railway Distributed Backend Node.
 *
 * <p>Key Responsibilities:
 * <ul>
 *   <li>Loads and validates {@link NodeConfig} from properties or environment.</li>
 *   <li>Initializes and starts Client TCP Server (for Desktop Client and Monitor).</li>
 *   <li>Initializes and starts Raft Peer TCP Server (for Node-to-Node consensus RPCs).</li>
 *   <li>Enforces channel and port isolation via dedicated {@link MessageDispatcher} instances.</li>
 *   <li>Provides baseline diagnostic handlers for {@code PING} (raw frame) and {@code NODE_STATUS}.</li>
 *   <li>Connects to local PostgreSQL instance via TV2's {@link ConnectionFactory} when configured.</li>
 *   <li>Registers clean shutdown hook to release sockets and ports gracefully.</li>
 * </ul>
 */
public class NodeMain implements AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(NodeMain.class.getName());
    public static final String APP_VERSION = "1.0.0-SNAPSHOT";

    private final NodeConfig config;
    private final RaftElectionComponent election;
    private final HandlerRegistry clientRegistry;
    private final HandlerRegistry raftRegistry;
    private final MessageDispatcher clientDispatcher;
    private final MessageDispatcher raftDispatcher;
    private final TcpServer clientServer;
    private final TcpServer raftServer;
    private final BookingService bookingService;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private Thread shutdownHook;
    private ElectionRuntime ownedElectionRuntime;
    private BookingQueue bookingQueue;
    private volatile DbStateLoader.NodeStartupState startupState;

    public NodeMain(NodeConfig config) {
        this(config, new UnavailableBookingService(), null,
                config.dbConfig() == null ? null : persistentHandler(config,
                        command -> { throw new BookingRequestHandler.NotLeaderException(null); },
                        timeout -> { throw new BookingRequestHandler.ReadUnavailableException(
                                "Raft read barrier is not wired"); }));
    }

    public NodeMain(NodeConfig config, BookingService bookingService) {
        this(config, bookingService, null);
    }

    public NodeMain(NodeConfig config, BookingService bookingService, RaftElectionComponent election) {
        this(config, bookingService, election, null);
    }

    /**
     * Composition boundary for TV2/TV3 and the Raft owner. Submitter completion must mean
     * Raft commit AND durable JDBC apply, never merely append acceptance. Read barrier must
     * await a committed/applied current-term NO_OP. This factory does not implement consensus.
     */
    public static NodeMain withPersistentBooking(NodeConfig config,
            BookingRequestHandler.CommandSubmitter submitter,
            BookingRequestHandler.ReadBarrier barrier, RaftElectionComponent election) {
        return new NodeMain(config, new UnavailableBookingService(), election,
                persistentHandler(config, submitter, barrier));
    }

    /** Production Raft consensus + persistent booking composition; requires all five voters. */
    public static NodeMain withElectionRuntime(NodeConfig config, Map<String, String> environment)
            throws Exception {
        var owner = new java.util.concurrent.atomic.AtomicReference<NodeMain>();
        var runtime = new ElectionRuntime(config, environment, failure -> {
            LOGGER.log(Level.SEVERE, "Raft runtime failed closed", failure);
            new Thread(() -> {
                NodeMain node = owner.get();
                if (node != null) node.stop();
            }, "raft-failure-shutdown").start();
        });
        try {
            var handler = persistentHandler(config, runtime.commandSubmitter(),
                    runtime.cancelCommandSubmitter(), runtime.readBarrier());
            var node = new NodeMain(config, new UnavailableBookingService(), runtime.election(), handler);
            if (!environment.getOrDefault("BOOKING_QUEUE_HOST", "").isBlank()) {
                node.bookingQueue = new BookingQueue(environment, config.nodeId(), handler,
                        () -> "LEADER".equals(runtime.election().status().role()));
                handler.enableQueueAdmission();
                node.clientRegistry.register(MessageType.BOOK_TICKET, node.bookingQueue::admit);
                node.clientRegistry.register(MessageType.CANCEL_TICKET, node.bookingQueue::admit);
                node.clientDispatcher.enableQueueAdmission();
            }
            node.ownedElectionRuntime = runtime;
            node.clientRegistry.register(MessageType.GET_REQUEST_RESULT,
                    req -> runtime.getRequestResultHandler().handleEnvelope(req, config.nodeId()));
            owner.set(node);
            return node;
        } catch (RuntimeException failure) {
            runtime.close();
            throw failure;
        }
    }

    /** Package-private factory for real multi-node TCP integration tests with custom storage/repo. */
    static NodeMain withCustomElectionRuntime(
            NodeConfig config,
            ElectionRuntime runtime,
            vn.nhom6.railway.booking.BookingRepository repository,
            BookingRequestHandler.SeatSnapshotReader seatSnapshotReader) {
        BookingRequestHandler.TicketHistoryReader historyReader =
                repository instanceof BookingRequestHandler.TicketHistoryReader thr ? thr : null;
        var handler = new BookingRequestHandler(
                runtime.commandSubmitter(),
                runtime.cancelCommandSubmitter(),
                runtime.readBarrier(),
                () -> UUID.randomUUID().toString(),
                Clock.systemUTC(),
                repository,
                seatSnapshotReader,
                historyReader,
                config.nodeId(),
                Duration.ofSeconds(3));
        var node = new NodeMain(config, new UnavailableBookingService(), runtime.election(), handler);
        node.ownedElectionRuntime = runtime;
        node.clientRegistry.register(MessageType.GET_REQUEST_RESULT,
                req -> runtime.getRequestResultHandler().handleEnvelope(req, config.nodeId()));
        return node;
    }

    private static BookingRequestHandler persistentHandler(NodeConfig config,
            BookingRequestHandler.CommandSubmitter submitter,
            BookingRequestHandler.ReadBarrier barrier) {
        return persistentHandler(config, submitter, null, barrier);
    }

    private static BookingRequestHandler persistentHandler(NodeConfig config,
            BookingRequestHandler.CommandSubmitter submitter,
            BookingRequestHandler.CancelCommandSubmitter cancelSubmitter,
            BookingRequestHandler.ReadBarrier barrier) {
        var repository = new JdbcBookingRepository(new ConnectionFactory(
                Objects.requireNonNull(config.dbConfig(), "Persistent booking requires DB configuration")));
        return new BookingRequestHandler(
                submitter,
                cancelSubmitter,
                barrier,
                () -> UUID.randomUUID().toString(),
                Clock.systemUTC(),
                repository,
                repository,
                repository,
                config.nodeId(),
                Duration.ofSeconds(3));
    }

    private NodeMain(NodeConfig config, BookingService bookingService,
            RaftElectionComponent election, BookingRequestHandler persistentBooking) {
        this.config = Objects.requireNonNull(config, "config must not be null");
        this.bookingService = Objects.requireNonNull(bookingService, "bookingService must not be null");
        this.election = election;

        this.clientRegistry = new HandlerRegistry();
        this.raftRegistry = new HandlerRegistry();

        LeaderRouter leaderRouter = resolveLeaderRouter(config.nodeId(), election, bookingService, persistentBooking);
        this.clientDispatcher = new MessageDispatcher(clientRegistry, MessageDispatcher.ChannelType.CLIENT, config.nodeId(), leaderRouter);
        this.raftDispatcher = new MessageDispatcher(raftRegistry, MessageDispatcher.ChannelType.PEER, config.nodeId());

        this.clientServer = new TcpServer(config.clientHost(), config.clientPort(), config.maxThreads(), config.soTimeoutMs());
        this.clientServer.setMessageHandler(clientDispatcher);

        this.raftServer = new TcpServer(config.raftHost(), config.raftPort(), config.maxThreads(), config.soTimeoutMs());
        this.raftServer.setMessageHandler(raftDispatcher);

        configureDefaultHandlers();
        if (persistentBooking != null) persistentBooking.register(clientRegistry);
        if (election != null) election.register(raftRegistry);
    }

    private void configureDefaultHandlers() {
        // 1. Raw Frame Handler on Client Server: PING -> PONG
        clientServer.setFrameHandler(payload -> {
            if (payload != null && payload.length == 4
                    && payload[0] == 'P' && payload[1] == 'I' && payload[2] == 'N' && payload[3] == 'G') {
                return "PONG".getBytes(StandardCharsets.UTF_8);
            }
            return null; // Fallthrough to MessageDispatcher
        });

        // 2. Status Handler on Client Server: NODE_STATUS -> NODE_STATUS_RESPONSE (SPEC-03 §5, TV3-D15)
        NodeStatusHandler statusHandler = new NodeStatusHandler(config.nodeId(), () -> {
            String role = "FOLLOWER";
            Long currentTerm = 0L;
            String leaderId = null;
            Long lastLogIndex = null;
            Long commitIndex = 0L;
            Long lastApplied = 0L;
            boolean storageHealthy = true;
            Map<String, Boolean> peers = ownedElectionRuntime != null
                    ? ownedElectionRuntime.peerConnectivitySnapshot()
                    : NodeStatusHandler.StatusSnapshot.defaultPeers(config.nodeId());

            var restored = startupState;
            if (restored != null) {
                role = "FOLLOWER";
                currentTerm = restored.currentTerm();
                commitIndex = restored.initialCommitIndex();
                lastApplied = restored.lastApplied();
                storageHealthy = true;
            }
            if (election != null) {
                try {
                    var snapshot = election.detailedStatus();
                    role = snapshot.role();
                    currentTerm = snapshot.currentTerm();
                    leaderId = snapshot.leaderId();
                    lastLogIndex = snapshot.lastLogIndex();
                    commitIndex = snapshot.commitIndex();
                    lastApplied = snapshot.lastApplied();
                    storageHealthy = snapshot.storageHealthy();
                } catch (Exception ignored) {}
            }

            return new NodeStatusHandler.StatusSnapshot(
                    role,
                    currentTerm,
                    leaderId,
                    lastLogIndex,
                    commitIndex,
                    lastApplied,
                    storageHealthy,
                    peers
            );
        });
        clientRegistry.registerStatusHandler(statusHandler);

        // 3. Booking Handlers on Client Server: BOOK_TICKET and GET_SEATS (SPEC-03 §4.1 / §4.2)
        clientRegistry.register(MessageType.BOOK_TICKET, new BookTicketHandler(bookingService, config.nodeId()));
        clientRegistry.register(MessageType.GET_SEATS, new GetSeatsHandler(bookingService, config.nodeId()));

        // 4. Result Lookup Handler on Client Server: GET_REQUEST_RESULT (SPEC-03 §4.4, TV3-D19)
        ResultLookup resultLookup = (bookingService instanceof ResultLookup rl)
                ? rl
                : reqId -> ResultLookup.LookupResult.unknown(reqId);
        clientRegistry.register(MessageType.GET_REQUEST_RESULT, new GetRequestResultHandler(resultLookup, config.nodeId(), clientDispatcher.getLeaderRouter()));
    }

    public BookingService getBookingService() {
        return bookingService;
    }

    /**
     * Starts the backend node runtime, binding servers and testing database connectivity.
     */
    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }

        printBanner();
        if (election == null) {
            LOGGER.warning("Election disabled: durable core and peer transport adapters were not supplied.");
        }

        // 1. Start Client TCP Server
        try {
            // D13 must finish before either socket accepts traffic or election timers run.
            startupState = null;
            if (config.dbConfig() != null) {
                var factory = new ConnectionFactory(config.dbConfig());
                startupState = new DbStateLoader(new JdbcRaftStorage(factory),
                        new JdbcBookingRepository(factory), factory).load();
                if (election != null) {
                    var restored = election.status();
                    if (restored.currentTerm() != startupState.currentTerm()
                            || restored.commitIndex() != startupState.initialCommitIndex()
                            || restored.lastApplied() != startupState.lastApplied()
                            || !"FOLLOWER".equals(restored.role()) || !restored.storageHealthy()) {
                        throw new IllegalStateException("Election state differs from D13 durable startup state");
                    }
                }
            }
            clientServer.start();
            raftServer.start();
            if (election != null) election.start();
            if (bookingQueue != null) bookingQueue.start();
        } catch (Exception failure) {
            clientServer.stop();
            raftServer.stop();
            closeElection();
            throw new IOException("Cannot start node runtime", failure);
        }

        System.out.println("[READY] " + config.nodeId() + " client=" + clientServer.getPort() + " raft=" + raftServer.getPort());
        System.out.flush();

        // 4. Register Shutdown Hook
        shutdownHook = new Thread(this::stop, "node-shutdown-hook-" + config.nodeId());
        Runtime.getRuntime().addShutdownHook(shutdownHook);

        running.set(true);
        LOGGER.info(() -> "Backend Node [" + config.nodeId() + "] initialized and ready for traffic.");
    }

    public DbStateLoader.NodeStartupState getStartupState() {
        return startupState;
    }

    private void printBanner() {
        System.out.println("================================================================================");
        System.out.println(" RAILWAY DISTRIBUTED SYSTEM - BACKEND NODE RUNTIME");
        System.out.println("================================================================================");
        System.out.println("  Node ID          : " + config.nodeId());
        System.out.println("  Cluster ID       : " + config.clusterId());
        System.out.println("  Client Port      : " + config.clientPort() + " (Host: " + config.clientHost() + ")");
        System.out.println("  Raft Peer Port   : " + config.raftPort() + " (Host: " + config.raftHost() + ")");
        if (config.dbConfig() != null) {
            System.out.println("  Database Target  : " + config.dbConfig().user() + "@" + config.dbConfig().host() + ":" + config.dbConfig().port() + "/" + config.dbConfig().dbName());
        } else {
            System.out.println("  Database Target  : None (In-Memory / Test Mode)");
        }
        System.out.println("================================================================================");
    }

    /**
     * Stops the backend node, releasing network servers and sockets cleanly.
     */
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) {
            closeElection();
            return;
        }

        LOGGER.info(() -> "Shutting down Backend Node [" + config.nodeId() + "]...");

        closeElection();

        // Stop network servers
        clientServer.stop();
        raftServer.stop();

        // Deregister shutdown hook if called programmatically
        if (shutdownHook != null && Thread.currentThread() != shutdownHook) {
            try {
                Runtime.getRuntime().removeShutdownHook(shutdownHook);
            } catch (IllegalStateException ignored) {}
        }

        LOGGER.info(() -> "Backend Node [" + config.nodeId() + "] shutdown cleanly completed.");
    }

    private void closeElection() {
        if (bookingQueue != null) bookingQueue.close();
        if (ownedElectionRuntime != null) ownedElectionRuntime.close();
        else if (election != null) election.close();
    }

    @Override
    public void close() {
        stop();
    }

    public NodeConfig getConfig() {
        return config;
    }

    public int getClientPort() {
        return clientServer.getPort();
    }

    public int getRaftPort() {
        return raftServer.getPort();
    }

    public boolean isRunning() {
        return running.get();
    }

    public HandlerRegistry getClientRegistry() {
        return clientRegistry;
    }

    public HandlerRegistry getRaftRegistry() {
        return raftRegistry;
    }

    public MessageDispatcher getClientDispatcher() {
        return clientDispatcher;
    }

    public MessageDispatcher getRaftDispatcher() {
        return raftDispatcher;
    }

    public TcpServer getClientServer() {
        return clientServer;
    }

    public TcpServer getRaftServer() {
        return raftServer;
    }

    private static LeaderRouter resolveLeaderRouter(
            String nodeId,
            RaftElectionComponent election,
            BookingService bookingService,
            BookingRequestHandler persistentBooking) {
        if (election != null) {
            return new LeaderRouter(nodeId, createRoleProvider(election, bookingService));
        }
        if (persistentBooking != null) {
            // When election is null but persistentBooking is supplied (e.g. commit test harness),
            // persistentBooking's CommandSubmitter is the authoritative boundary for leadership/commit.
            return null;
        }
        if (!(bookingService instanceof UnavailableBookingService)) {
            return new LeaderRouter(nodeId, createRoleProvider(null, bookingService));
        }
        return null;
    }

    private static LeaderRouter.RoleProvider createRoleProvider(RaftElectionComponent election, BookingService bookingService) {
        return () -> {
            vn.nhom6.railway.raft.core.Role role = vn.nhom6.railway.raft.core.Role.FOLLOWER;
            long term = 0L;
            String hint = null;

            if (bookingService != null) {
                if (bookingService.isLeader()) {
                    role = vn.nhom6.railway.raft.core.Role.LEADER;
                }
                hint = bookingService.getLeaderHint();
            }

            if (election != null) {
                try {
                    var status = election.detailedStatus();
                    role = vn.nhom6.railway.raft.core.Role.valueOf(status.role());
                    term = status.currentTerm();
                    if (status.leaderId() != null && !status.leaderId().isBlank()) {
                        hint = status.leaderId();
                    }
                } catch (Exception ignored) {}
            }

            return new LeaderRouter.RoleSnapshot(role, term, hint);
        };
    }

    public static void main(String[] args) {
        if (args.length > 0) {
            String firstArg = args[0].trim();
            if ("--help".equalsIgnoreCase(firstArg) || "-h".equalsIgnoreCase(firstArg)) {
                System.out.println("Usage: NodeMain [<config-properties-file>]");
                System.out.println("Options:");
                System.out.println("  -h, --help     Show this help message");
                System.out.println("  -v, --version  Show application version");
                System.exit(0);
            }
            if ("--version".equalsIgnoreCase(firstArg) || "-v".equalsIgnoreCase(firstArg)) {
                System.out.println("Railway Distributed Backend Node v" + APP_VERSION);
                System.exit(0);
            }
        }

        String configPath = args.length > 0 ? args[0] : null;
        try {
            NodeConfig config = NodeConfig.load(configPath);
            NodeMain node = System.getenv("NODE_PEERS") == null
                    ? new NodeMain(config) : withElectionRuntime(config, System.getenv());
            node.start();

            // Keep main process thread alive
            Thread.currentThread().join();
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            LOGGER.info("Main thread interrupted, exiting.");
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Fatal error during NodeMain startup: " + e.getMessage(), e);
            System.exit(1);
        }
    }
}
