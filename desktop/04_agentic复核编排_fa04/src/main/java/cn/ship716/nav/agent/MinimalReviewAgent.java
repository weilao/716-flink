package cn.ship716.nav.agent;

import org.apache.flink.agents.api.EventType;
import org.apache.flink.agents.api.InputEvent;
import org.apache.flink.agents.api.OutputEvent;
import org.apache.flink.agents.api.agents.Agent;
import org.apache.flink.agents.api.annotation.Action;
import org.apache.flink.agents.api.context.RunnerContext;

public final class MinimalReviewAgent extends Agent {
    @Action(EventType.InputEvent)
    public static void review(InputEvent event, RunnerContext context) {
        context.sendEvent(new OutputEvent("FA-0.4.0: " + event.getInput()));
    }
}
