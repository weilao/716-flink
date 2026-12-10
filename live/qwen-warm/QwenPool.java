package lab716.warm;

import java.lang.instrument.Instrumentation;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.*;
import pemja.core.PythonInterpreter;
import pemja.core.PythonInterpreterConfig;

/** One CUDA owner thread per decoder TaskManager. No Flink job class references here. */
public final class QwenPool {
    private static final ExecutorService owner = Executors.newSingleThreadExecutor(r -> {
        Thread thread = new Thread(r, "resident-qwen");
        thread.setDaemon(true);
        return thread;
    });
    private static PythonInterpreter python;
    private static Future<?> startup;
    private static String lease;

    public static void premain(String directory, Instrumentation unused) {
        Path home = Path.of(directory);
        System.setProperty("lab716.qwen.pool", "true");
        startup = owner.submit(() -> {
            var options = PythonInterpreterConfig.newBuilder()
                    .setPythonExec(System.getenv("QWEN_POOL_PYTHON"))
                    .addPythonPaths(home.toString(), System.getenv("QWEN_POOL_MODULES"))
                    .setExcType(PythonInterpreterConfig.ExecType.MULTI_THREAD).build();
            python = new PythonInterpreter(options);
            python.exec("from resident_qwen import Resident\nresident = Resident()");
            return null;
        });
    }

    private static <T> T run(Callable<T> work) throws Exception {
        Future<T> result = owner.submit(work);
        // Finishing a binding transition is essential even if Flink cancels open().
        boolean interrupted = false;
        try {
            for (;;) {
                try { return result.get(); }
                catch (InterruptedException e) { interrupted = true; }
                catch (ExecutionException e) { throw new IllegalStateException(e.getCause()); }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    public static String acquire(String config) throws Exception {
        startup.get();
        return run(() -> {
            if (lease != null) throw new IllegalStateException("Qwen already leased");
            python.invokeMethod("resident", "activate", config);
            python.exec("decoder = resident.engine");
            lease = UUID.randomUUID().toString();
            return lease;
        });
    }

    private static void check(String token) {
        if (token == null || !token.equals(lease)) throw new IllegalStateException("Stale Qwen lease");
    }

    public static Object call(String token, String method, Object[] args) throws Exception {
        return run(() -> {
            check(token);
            return python.invokeMethod("decoder", method, args);
        });
    }

    public static void release(String token) throws Exception {
        run(() -> {
            check(token);
            python.invokeMethod("resident", "release");
            python.exec("del decoder");
            lease = null;
            owner.submit(() -> { python.invokeMethod("resident", "preload"); return null; });
            return null;
        });
    }
}
