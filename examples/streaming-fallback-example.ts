import { DataSource, ApiClientFeatures, Engine, SseDeltaEventStream, ApiDataSource, StreamingDriver, PollingDriver, PollingRefreshPolicy, FanOutDataSink, DataSink } from "../src";
import { FetchModeController, ModeCoordinatorDriver } from "../src/streaming/coordinator";

class DemoDataSource implements DataSource {
    private version = 0;

    async pull(push: (snapshot: ApiClientFeatures) => Promise<void>): Promise<"success"> {
        this.version += 1;
        const snapshot: ApiClientFeatures = {
            features: [],
            segments: [],
            version: this.version,
        };
        await push(snapshot);
        return "success";
    }
}

class LoggingSink implements DataSink {
    async accept(snapshot: ApiClientFeatures): Promise<void> {
        console.log("Received snapshot");
    }
}

async function main() {
    const engine = new Engine();
    const initialDataSource = new DemoDataSource();
    const modeController = new FetchModeController("streaming");

    // Probably swap these for a locally running instance, there seems to be a bug in the Unleash side of
    // streaming that means that large feature sets take up to a minute to generate hydration events for
    const apiKey = "*:development.e0a591cf50d8bff42f852a89f1466a0cb5d2a457ac42385682640f08";
    const url = "https://sandbox.getunleash.io/enterprise/api/client";

    const eventStream = new SseDeltaEventStream({
        url: url + "/streaming",
        headers: {
            "Authorization": apiKey,
        },
        appName: "demo-app",
        instanceId: "demo-instance",
    }, modeController);

    const apiDataSource = new ApiDataSource(
        url + "/features",
        apiKey
        , modeController
    );

    const sinks = new FanOutDataSink(engine, new LoggingSink);

    const streamingDriver = new StreamingDriver(apiDataSource, eventStream, sinks);
    const pollingDriver = new PollingDriver(
        apiDataSource,
        sinks,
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