package vn.nhom6.railway.client;

/**
 * Điểm khởi chạy chính không kế thừa {@link javafx.application.Application} (TASK TV1-D29).
 * <p>
 * Giúp JavaFX nạp classpath an toàn khi thực thi qua {@code java -jar} hoặc {@code jpackage}
 * trên JVM 21 mà không bị chặn bởi cơ chế kiểm tra module-path JavaFX runtime.
 */
public final class MainLauncher {

    private MainLauncher() {
        // Utility launcher class
    }

    public static void main(String[] args) {
        App.main(args);
    }
}
