import { ApiDataSource, DataSource, Engine, FanOutDataSink, PollingDriver, PollingRefreshPolicy, Snapshot, SseDeltaEventStream, StreamingDriver } from "../src";
import { FetchModeController, ModeCoordinatorDriver } from "../src/mode-control/coordinator";

class DemoDataSource implements DataSource {
    private version = 0;

    async pull(push: (snapshot: Snapshot) => Promise<void>): Promise<"success"> {
        this.version += 1;
        const snapshot: Snapshot = {
            features: [],
            segments: [],
            version: this.version,
        };
        await push(snapshot);
        return "success";
    }
}

async function main() {
    const engine = new Engine();
    const initialDataSource = new DemoDataSource();
    const modeController = new FetchModeController("streaming");

    const eventStream = new SseDeltaEventStream({
        url: "http://localhost:4242/api/client/streaming",
        headers: {
            "Authorization": "*:development.0e244a346fec7bca236182d59ffa232baa16c14c68acb2ec21b2c1d3",
        },
        appName: "demo-app",
        instanceId: "demo-instance",
    }, modeController);

    const apiDataSource = new ApiDataSource(
        "http://localhost:4242/api/client/features",
        "*:development.0e244a346fec7bca236182d59ffa232baa16c14c68acb2ec21b2c1d3"
        , modeController
    );

    const streamingDriver = new StreamingDriver(initialDataSource, eventStream, engine);
    const pollingDriver = new PollingDriver(
        apiDataSource,
        engine,
        new PollingRefreshPolicy(15000),
    );

    const choiceDriver = new ModeCoordinatorDriver(modeController, pollingDriver, streamingDriver);

    await choiceDriver.start();

    process.stdout.write('\x1Bc');

    //this isn't actually implemented in Unleash yet so we'll drive it forward ourselves
    setTimeout(() => {
        modeController.setServerMode("polling");
    }, 10000);

    setInterval(() => {
        process.stdout.write('\x1Bc');
        console.log("Current polling mode is", modeController.getMode())
        const isEnabled = engine.isEnabled("test-feature", { userId: "user123" });
        console.log(`Feature 'test-feature' enabled for user123: ${isEnabled}`);
    }, 50);

}

main().catch(err => {
    console.error("Error in streaming fallback example:", err);
    process.exit(1);
});