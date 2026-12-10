package lab716.warm;
import java.nio.file.*;
import java.util.UUID;
import java.util.concurrent.*;
import java.lang.instrument.Instrumentation;
import pemja.core.PythonInterpreter;
import pemja.core.PythonInterpreterConfig;

public final class DetectorPool {
    private static final ExecutorService thread=Executors.newSingleThreadExecutor(task->{
        Thread t=new Thread(task,"resident-yolo"); t.setDaemon(true); return t;
    });
    private static Future<?> ready;
    private static PythonInterpreter python;
    private static Path root;
    private static String role,lease;
    private static final String session=UUID.randomUUID().toString();
    public static void premain(String args, Instrumentation unused) {
        root=Path.of(System.getProperty("user.dir")).toAbsolutePath();
        role=args;
        if (!role.matches("detector-(73|76|77)")) throw new IllegalArgumentException(role);
        System.setProperty("lab716.warm.yolo","true");
        ready=thread.submit(()->{
            try {
                mark("warming");
                var config=PythonInterpreterConfig.newBuilder()
                    .setPythonExec(root.resolve("python312/bin/python3.12").toString())
                    .addPythonPaths(root.resolve("warm-standby").toString())
                    .setExcType(PythonInterpreterConfig.ExecType.MULTI_THREAD).build();
                python=new PythonInterpreter(config);
                python.set("root",root.toString());
                python.exec("from warm_yolo import Resident\nresident = Resident(root)");
                mark("warm");
            } catch (Throwable e) {
                mark("failed"); e.printStackTrace(System.err); throw new IllegalStateException(e);
            }
        });
    }
    private static void mark(String state) {
        try {
            Path path=root.resolve("warm-standby").resolve(role+"-warm.json");
            Path tmp=Files.createTempFile(path.getParent(),role,".tmp");
            Files.writeString(tmp,String.format("{\"pid\":%d,\"thread\":%d,\"session\":\"%s\",\"state\":\"%s\",\"atMs\":%d}",ProcessHandle.current().pid(),Thread.currentThread().getId(),session,state,System.currentTimeMillis()));
            Files.move(tmp,path,StandardCopyOption.REPLACE_EXISTING,StandardCopyOption.ATOMIC_MOVE);
            System.out.println("resident_yolo "+role+" "+session+" "+state+" pid="+ProcessHandle.current().pid()+" thread="+Thread.currentThread().getId());
        } catch (Exception e) {throw new IllegalStateException(e);}
    }
    private static <T> T invoke(Callable<T> call) throws Exception {
        try {return thread.submit(call).get();}
        catch (ExecutionException e) {throw new IllegalStateException(e.getCause());}
    }
    public static String acquire(String config) throws Exception {
        ready.get();
        return invoke(()->{
            if(lease!=null)throw new IllegalStateException("Detector session in use");
            python.invokeMethod("resident","activate",config);
            lease=UUID.randomUUID().toString(); mark("active");return lease;
        });
    }
    public static String infer(String token,String request) throws Exception {
        return invoke(()->{check(token);return (String)python.invokeMethod("resident","infer",request);});
    }
    public static void release(String token) throws Exception {
        invoke(()->{check(token);python.invokeMethod("resident","release");lease=null;mark("warm");return null;});
    }
    private static void check(String token) {
        if(token==null||!token.equals(lease))throw new IllegalStateException("Invalid detector lease");
    }
}