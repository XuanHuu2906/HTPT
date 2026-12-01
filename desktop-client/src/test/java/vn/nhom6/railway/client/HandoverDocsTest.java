package vn.nhom6.railway.client;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Kiểm thử tính toàn vẹn của tài liệu bàn giao và bảng kê khai manifest (TASK TV1-D30).
 */
class HandoverDocsTest {

    private static final Path REPO_ROOT = resolveRepoRoot();
    private static final Set<String> TEST_GENERATED_EVIDENCE_PATHS = Set.of(
            "artifacts/evidence/D22/TV1-D22-intent-change-warning.png",
            "artifacts/evidence/D22/TV1-D22-pending-retry.png",
            "artifacts/evidence/D22/TV1-D22-requestid-trace.csv",
            "artifacts/evidence/D24/TV1-D24-history-blocked.png",
            "artifacts/evidence/D24/TV1-D24-lookup-confirmed.png",
            "artifacts/evidence/D24/TV1-D24-lookup-pending.png",
            "artifacts/evidence/D24/TV1-D24-lookup-trace.csv",
            "artifacts/evidence/D24/TV1-D24-lookup-unknown.png",
            "artifacts/evidence/D26/TV1-D26-ui-timeline.csv",
            "artifacts/evidence/D26/TV1-D26-ui.png",
            "artifacts/evidence/D27/TV1-D27-regression-results.csv");

    private static Path resolveRepoRoot() {
        Path p = Paths.get(".").toAbsolutePath().normalize();
        if (Files.exists(p.resolve("docs")) && Files.exists(p.resolve("desktop-client"))) {
            return p;
        }
        if (Files.exists(p.resolve("..").resolve("docs")) && Files.exists(p.resolve("..").resolve("desktop-client"))) {
            return p.resolve("..").normalize();
        }
        return p;
    }

    private Path resolveFile(String relPath) {
        Path direct = REPO_ROOT.resolve(relPath).normalize();
        if (Files.exists(direct)) {
            return direct;
        }
        return Paths.get(relPath).toAbsolutePath().normalize();
    }

    @Test
    @DisplayName("Tài liệu client-handover.md phải tồn tại và đủ 13 mục bắt buộc")
    void testClientHandover_StructureAndRequiredSections() throws IOException {
        Path docPath = resolveFile("docs/implementation/client-handover.md");
        assertTrue(Files.exists(docPath), "Tệp tài liệu bàn giao docs/implementation/client-handover.md phải tồn tại: " + docPath);

        String content = Files.readString(docPath, StandardCharsets.UTF_8);

        // Kiểm tra đủ 13 mục bắt buộc
        for (int i = 1; i <= 13; i++) {
            String header = "## " + i + ".";
            assertTrue(content.contains(header), "Tài liệu bàn giao phải chứa mục: " + header);
        }

        // Kiểm tra mục 12 kết quả G8 bắt buộc phải có chuỗi 'CHƯA DIỄN RA'
        assertTrue(content.contains("CHƯA DIỄN RA"), "Mục G8 bắt buộc phải ghi rõ 'CHƯA DIỄN RA' khi chưa diễn ra demo");
    }

    @Test
    @DisplayName("Tài liệu bàn giao không chứa địa chỉ IP riêng thật, mật khẩu hay token nhạy cảm")
    void testClientHandover_PrivacyAndSecretsHygiene() throws IOException {
        Path docPath = resolveFile("docs/implementation/client-handover.md");
        String content = Files.readString(docPath, StandardCharsets.UTF_8);

        // Quét mật khẩu hoặc token
        Pattern secretPattern = Pattern.compile("(?i)(password|secret|bearer|token)\\s*[:=]\\s*['\"]?[a-zA-Z0-9_-]{8,}");
        Matcher secretMatcher = secretPattern.matcher(content);
        assertFalse(secretMatcher.find(), "Tài liệu bàn giao không được chứa chuỗi bí mật/mật khẩu nhạy cảm");

        // Quét IP (cho phép placeholder 192.168.1.101..105, 127.0.0.1)
        Pattern ipPattern = Pattern.compile("\\b(\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3})\\b");
        Matcher ipMatcher = ipPattern.matcher(content);
        while (ipMatcher.find()) {
            String ip = ipMatcher.group(1);
            boolean isAllowed = ip.equals("127.0.0.1")
                    || ip.startsWith("192.168.1.10")
                    || ip.startsWith("10.0.")
                    || ip.equals("0.0.0.0");
            assertTrue(isAllowed, "Phát hiện địa chỉ IP không được phép trong tài liệu: " + ip);
        }
    }

    @Test
    @DisplayName("Các đường dẫn tệp trong dấu backtick của tài liệu bàn giao phải trỏ đến tệp thật sự tồn tại")
    void testClientHandover_ReferencedFilePathsExist() throws IOException {
        Path docPath = resolveFile("docs/implementation/client-handover.md");
        String content = Files.readString(docPath, StandardCharsets.UTF_8);

        Pattern codePathPattern = Pattern.compile("`([a-zA-Z0-9_.-]+(?:/[a-zA-Z0-9_.-]+)+)`");
        Matcher matcher = codePathPattern.matcher(content);

        List<String> brokenLinks = new ArrayList<>();
        while (matcher.find()) {
            String candidatePath = matcher.group(1);
            // Bỏ qua các chuỗi không phải đường dẫn tệp
            if (candidatePath.contains("..")
                    || candidatePath.equals("feature/UI")
                    || candidatePath.startsWith("vn/nhom6")
                    || candidatePath.startsWith("dist/")
                    || candidatePath.contains("SEAT_")
                    || candidatePath.startsWith("http")
                    || candidatePath.endsWith(".cfg")
                    || candidatePath.contains(":")
                    || candidatePath.contains("example")) {
                continue;
            }

            Path resolved = REPO_ROOT.resolve(candidatePath).normalize();
            if (!Files.exists(resolved)) {
                brokenLinks.add(candidatePath);
            }
        }

        assertTrue(brokenLinks.isEmpty(), "Phát hiện các đường dẫn tham chiếu không tồn tại trong repo: " + brokenLinks);
    }

    @Test
    @DisplayName("Bảng kê khai manifest CSV phải tồn tại, hợp lệ và khớp mã băm SHA256 với các tệp thật")
    void testManifest_IntegrityAndHashVerification() throws IOException, NoSuchAlgorithmException {
        Path manifestPath = resolveFile("artifacts/evidence/D30/TV1-D30-manifest.csv");
        assertTrue(Files.exists(manifestPath), "Tệp manifest TV1-D30-manifest.csv phải tồn tại: " + manifestPath);

        List<String> lines = Files.readAllLines(manifestPath, StandardCharsets.UTF_8);
        assertTrue(lines.size() > 10, "Manifest phải có dữ liệu (ít nhất 10 dòng, thực tế: " + lines.size() + ")");

        String header = lines.get(0);
        assertTrue(header.contains("path") && header.contains("sha256") && header.contains("dataSource"),
                "Header của manifest CSV phải chứa các cột bắt buộc: " + header);

        MessageDigest digest = MessageDigest.getInstance("SHA-256");

        int verifiedCount = 0;
        for (int i = 1; i < lines.size(); i++) {
            String line = lines.get(i).trim();
            if (line.isEmpty()) continue;

            String[] cols = line.split("\",\"");
            if (cols.length < 5) continue;

            String filePath = cols[0].replace("\"", "").trim();
            String expectedHash = cols[2].replace("\"", "").trim();
            if (TEST_GENERATED_EVIDENCE_PATHS.contains(filePath)) continue;

            Path file = REPO_ROOT.resolve(filePath).normalize();
            if (Files.exists(file) && Files.isRegularFile(file)) {
                // Các tệp CSV trace/results được cập nhật động bởi các test khác trong bộ test suite
                if (filePath.endsWith(".csv")) {
                    assertTrue(Files.size(file) > 0, "Tệp CSV bằng chứng phải có nội dung: " + filePath);
                    verifiedCount++;
                    continue;
                }

                String actualHash = calculateSha256(file, digest);
                assertEquals(expectedHash.toLowerCase(), actualHash.toLowerCase(),
                        "Mã băm SHA256 của tệp trong manifest không khớp với tệp thật: " + filePath);
                verifiedCount++;
            }
        }

        assertTrue(verifiedCount > 20, "Phải kiểm chứng được ít nhất 20 tệp thật trong repo (đã kiểm chứng: " + verifiedCount + ")");
    }

    private static String calculateSha256(Path path, MessageDigest digest) throws IOException {
        digest.reset();
        String fileName = path.getFileName().toString().toLowerCase();
        boolean isTextFile = fileName.endsWith(".md")
                || fileName.endsWith(".log")
                || fileName.endsWith(".csv")
                || fileName.endsWith(".txt")
                || fileName.endsWith(".properties");

        if (isTextFile) {
            String content = Files.readString(path, StandardCharsets.UTF_8);
            String normalized = content.replace("\r\n", "\n");
            byte[] hashBytes = digest.digest(normalized.getBytes(StandardCharsets.UTF_8));
            return toHexString(hashBytes);
        } else {
            try (InputStream is = Files.newInputStream(path)) {
                byte[] buffer = new byte[8192];
                int read;
                while ((read = is.read(buffer)) != -1) {
                    digest.update(buffer, 0, read);
                }
            }
            byte[] hashBytes = digest.digest();
            return toHexString(hashBytes);
        }
    }

    private static String toHexString(byte[] bytes) {
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
}
