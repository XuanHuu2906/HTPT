package vn.nhom6.railway.client;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import vn.nhom6.railway.client.network.ClientConfig;
import vn.nhom6.railway.client.storage.PersistentPendingJournal;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kiểm thử tính đúng đắn của cấu hình đóng gói và thư mục dữ liệu người dùng (TASK TV1-D29).
 */
class ClientPackagingConfigTest {

    private String originalJournalDir;
    private String originalClientConfig;
    private String originalReleaseMode;

    @BeforeEach
    void setUp() {
        originalJournalDir = System.getProperty("railway.journal.dir");
        originalClientConfig = System.getProperty("client.config");
        originalReleaseMode = System.getProperty("release.mode");
    }

    @AfterEach
    void tearDown() {
        restoreProp("railway.journal.dir", originalJournalDir);
        restoreProp("client.config", originalClientConfig);
        restoreProp("release.mode", originalReleaseMode);
    }

    private void restoreProp(String key, String value) {
        if (value != null) {
            System.setProperty(key, value);
        } else {
            System.clearProperty(key);
        }
    }

    @Test
    @DisplayName("Thư mục Journal tôn trọng System property -Drailway.journal.dir cao nhất")
    void testResolveDefaultJournalDirectory_HonorsSystemProperty(@TempDir Path tempDir) {
        Path customJournal = tempDir.resolve("custom-journal-dir");
        System.setProperty("railway.journal.dir", customJournal.toString());

        Path resolved = PersistentPendingJournal.resolveDefaultJournalDirectory();
        assertEquals(customJournal.toAbsolutePath().normalize(), resolved);
    }

    @Test
    @DisplayName("Thư mục Journal mặc định nằm trong dữ liệu người dùng (LOCALAPPDATA hoặc user.home)")
    void testResolveDefaultJournalDirectory_DefaultsToUserData() {
        System.clearProperty("railway.journal.dir");
        Path resolved = PersistentPendingJournal.resolveDefaultJournalDirectory();

        assertNotNull(resolved);
        String resolvedStr = resolved.toString();

        String localAppData = System.getenv("LOCALAPPDATA");
        if (localAppData != null && !localAppData.isBlank()) {
            assertTrue(resolvedStr.startsWith(localAppData) || resolvedStr.contains("railway-client"),
                    "Đường dẫn mặc định trên Windows phải nằm trong LOCALAPPDATA hoặc railway-client: " + resolvedStr);
        } else {
            String userHome = System.getProperty("user.home");
            assertTrue(resolvedStr.startsWith(userHome),
                    "Đường dẫn mặc định phải nằm trong user.home: " + resolvedStr);
        }
        // Tuyệt đối không trỏ vào Program Files hay thư mục làm việc hiện tại mà không có quyền
        assertFalse(resolvedStr.contains("Program Files"), "Mặc định không được nằm trong Program Files: " + resolvedStr);
    }

    @Test
    @DisplayName("Tìm kiếm tệp cấu hình ngoài ổn định với đường dẫn có khoảng trắng và dấu tiếng Việt")
    void testExternalConfigFileDiscovery_WithCustomDirectoryAndSpaces(@TempDir Path tempDir) throws IOException {
        Path nestedWithSpaces = tempDir.resolve("Cấu Hình Ứng Dụng Tàu Hỏa/config");
        Files.createDirectories(nestedWithSpaces);
        Path externalConfigFile = nestedWithSpaces.resolve("client.properties");

        String content = """
                cluster.profile=dev
                client.mode=socket
                dev.cluster.nodes=node-1
                dev.node.node-1.client.host=127.0.0.1
                dev.node.node-1.client.port=9101
                """;
        Files.writeString(externalConfigFile, content, StandardCharsets.UTF_8);

        // Nạp qua fromFile
        ClientConfig config = ClientConfig.fromFile(externalConfigFile);
        assertNotNull(config);
        assertEquals("dev", config.getProfile());
        assertEquals("127.0.0.1", config.getEndpoint("node-1").host());
        assertEquals(9101, config.getEndpoint("node-1").port());
    }

    @Test
    @DisplayName("Thẩm tra chế độ RELEASE fail-fast khi cấu hình chứa IP placeholder hoặc Docker hostname")
    void testReleaseMode_FailsFastOnPlaceholderInExternalConfig(@TempDir Path tempDir) throws IOException {
        Path placeholderConfigFile = tempDir.resolve("client-lan-placeholder.properties");
        String content = """
                release.mode=true
                cluster.profile=lan
                client.mode=socket
                lan.cluster.nodes=node-1,node-2
                lan.node.node-1.client.host=192.168.1.101
                lan.node.node-1.client.port=9100
                lan.node.node-2.client.host=192.168.1.102
                lan.node.node-2.client.port=9100
                """;
        Files.writeString(placeholderConfigFile, content, StandardCharsets.UTF_8);

        // Phải ném IllegalStateException ngay khi nạp cấu hình vì release mode cấm IP placeholder
        IllegalStateException ex = assertThrows(IllegalStateException.class, () -> ClientConfig.fromFile(placeholderConfigFile));
        assertTrue(ex.getMessage().contains("placeholder") || ex.getMessage().contains("LAN") || ex.getMessage().contains("192.168.1.101"),
                "Thông điệp lỗi phải nêu rõ lý do từ chối IP placeholder: " + ex.getMessage());
    }

    @Test
    @DisplayName("System properties có độ ưu tiên cao nhất, ghi đè giá trị từ tệp cấu hình ngoài")
    void testConfigPrecedence_SystemPropertyOverExternalFile(@TempDir Path tempDir) throws IOException {
        Path externalConfigFile = tempDir.resolve("client.properties");
        String content = """
                cluster.profile=dev
                client.mode=socket
                client.connectTimeoutMs=3000
                dev.cluster.nodes=node-1
                dev.node.node-1.client.host=127.0.0.1
                dev.node.node-1.client.port=9101
                """;
        Files.writeString(externalConfigFile, content, StandardCharsets.UTF_8);

        // Ghi đè timeout qua sysProps
        Map<String, String> sysProps = Map.of(
                "client.config", externalConfigFile.toAbsolutePath().toString(),
                "client.connectTimeoutMs", "7777"
        );

        ClientConfig config = ClientConfig.loadWithOverrides(null, sysProps, null);
        assertEquals(7777, config.getConnectTimeoutMs(), "System Property phải ghi đè connectTimeoutMs của file");
        assertEquals(9101, config.getEndpoint("node-1").port());
    }
}
