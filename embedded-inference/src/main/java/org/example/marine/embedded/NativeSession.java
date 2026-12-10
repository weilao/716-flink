package org.example.marine.embedded;

import pemja.core.PythonInterpreter;
import pemja.core.PythonInterpreterConfig;
import com.fasterxml.jackson.databind.JsonNode;

final class NativeSession implements AutoCloseable {
    private final PythonInterpreter python;
    private final boolean decoder;

    NativeSession(String kind, String config) throws Exception {
        JsonNode options = EmbeddedJob.JSON.readTree(config);
        decoder = kind.equals("qwen");
        python = new PythonInterpreter(PythonInterpreterConfig.newBuilder()
                .setPythonExec(decoder && "vllm".equals(options.path("inferenceBackend").asText())
                        ? options.path("vllmPython").asText(options.required("python").asText())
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
        return python.invokeMethod("session", method, args);
    }

    @Override public void close() {
        try {
            if (decoder) call("close");
        } finally {
            python.close();
        }
    }
}
