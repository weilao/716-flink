package cn.ship716.nav.agent;

import java.net.URI;
import java.net.http.HttpRequest;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Review workers run one desktop policy evaluation at a time. Retried evaluations restart the ordinal. */
final class DesktopReviewTrace {
    private static final ThreadLocal<DesktopReviewTrace> active=new ThreadLocal<>();
    final String scope;
    int ordinal;
    DesktopReviewTrace(String scope){this.scope=scope;}
    static void enter(String run,String review){
        var bytes=(run+"\n"+review).getBytes(StandardCharsets.UTF_8);
        active.set(new DesktopReviewTrace(Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)));
    }
    static void bind(HttpRequest.Builder request, URI uri) {
        var trace=active.get();
        if(trace!=null && (uri.getPath().endsWith("/compare") || uri.getPath().endsWith("/evidence/vlm")))
            request.header("X-Desktop-Review",trace.scope+"."+trace.ordinal++);
    }
}
