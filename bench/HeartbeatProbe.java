import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.HeartbeatManagerOptions;
import org.apache.flink.configuration.RpcOptions;

/** Read the container's generated config with its own Flink distribution. */
public class HeartbeatProbe {
    public static void main(String[] args) {
        var config = GlobalConfiguration.loadConfiguration("/opt/flink/conf");
        var options = new ConfigOption<?>[] {
            HeartbeatManagerOptions.HEARTBEAT_INTERVAL,
            HeartbeatManagerOptions.HEARTBEAT_TIMEOUT,
            HeartbeatManagerOptions.HEARTBEAT_RPC_FAILURE_THRESHOLD,
            RpcOptions.ASK_TIMEOUT_DURATION
        };
        for (var option : options) {
            System.out.printf("CHECK %s=%s explicit=%s%n",
                    option.key(), config.get(option), config.contains(option));
        }
    }
}
