package org.example.marine.embedded;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import pemja.core.PythonInterpreter;
import pemja.core.PythonInterpreterConfig;
import com.fasterxml.jackson.databind.JsonNode;

final class NativeSession implements AutoCloseable {
    private PythonInterpreter python;
    private final boolean decoder;
    private String lease;
    private Method dispatch, release;

    private static Object invoke(Method m, Object... args) {
        try { return m.invoke(null, args); }
        catch (InvocationTargetException e) { throw new IllegalStateException(e.getCause()); }
        catch (ReflectiveOperationException e) { throw new IllegalStateException(e); }
    }

    NativeSession(String kind, String config) throws Exception {
        JsonNode options = EmbeddedJob.JSON.readTree(config);
        decoder = kind.equals("qwen");
        boolean vllm = decoder && "vllm".equals(options.path("inferenceBackend").asText());
        if (vllm && Boolean.getBoolean("lab716.qwen.pool")) {
            Class<?> pool = Class.forName("lab716.warm.QwenPool", true, ClassLoader.getSystemClassLoader());
            dispatch = pool.getMethod("call", String.class, String.class, Object[].class);
            release = pool.getMethod("release", String.class);
            lease = (String)invoke(pool.getMethod("acquire", String.class), config);
            return;
        }
        python = new PythonInterpreter(PythonInterpreterConfig.newBuilder()
                .setPythonExec(vllm ? options.path("vllmPython").asText(options.required("python").asText())
                                     : options.required("python").asText())
                .addPythonPaths(options.required("moduleDir").asText())
                .setExcType(PythonInterpreterConfig.ExecType.MULTI_THREAD).build());
        try {
            python.exec("from marine_native import create");
            python.set("kind", kind);
            python.set("options", config);
            python.set("host_pid", ProcessHandle.current().pid());
            python.exec("session = create(kind, options, host_pid)");
        } catch (Throwable e) {
            python.close();
            throw e;
        }
    }

    Object call(String method, Object... args) {
        if (dispatch != null) return invoke(dispatch, lease, method, args);
        return python.invokeMethod("session", method, args);
    }

    @Override public void close() {
        if (release != null) {
            if (lease != null) { invoke(release, lease); lease = null; }
        } else if (python != null) {
            try { if (decoder) call("close"); }
            finally { python.close(); python = null; }
        }
    }
}
