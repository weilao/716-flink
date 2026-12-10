package cn.ship716.nav.agent;

import org.apache.flink.agents.api.AgentsExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class Stage0Main {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment flink = StreamExecutionEnvironment.getExecutionEnvironment();
        flink.setParallelism(1);
        AgentsExecutionEnvironment agents = AgentsExecutionEnvironment.getExecutionEnvironment(flink);
        DataStream<Object> result = agents.fromDataStream(flink.fromData("stage0-ok"), value -> value)
                .apply(new MinimalReviewAgent()).toDataStream();
        result.print();
        agents.execute("stage0-flink-agents-040");
    }
}
