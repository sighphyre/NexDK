import { Engine, FanOutDataSink, FileBackup, ApiDataSource, PollingDriver, PollingRefreshPolicy, LeftPrioritySource, DataSource, ApiClientFeatures, RefreshOutcome } from "../src";

class MockBootStrapDataSource implements DataSource {
    pull(accept: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        return new Promise((resolve) => {
            setTimeout(() => {
                const snapshot: ApiClientFeatures = {
                    features: [],
                    segments: [],
                    version: 1,
                };
                accept(snapshot).then(() => {
                    resolve("success");
                });
            }, 1000);
        })
    }
}


async function main() {
    const apiKey = "*:development.e0a591cf50d8bff42f852a89f1466a0cb5d2a457ac42385682640f08";
    const url = "https://sandbox.getunleash.io/enterprise/api/client/features";

    const filePersistence = new FileBackup("backup.json");
    const bootstrapSource = new MockBootStrapDataSource();
    const apiDataSource = new ApiDataSource(
        url,
        apiKey,
    );

    // This is actually the correct startup flow for an SDK. The only SDK that actually works like this is Node.
    // What we do here is attempt to resolve 3 data sources in order of priority:
    // 1. The API source - this is the main source of truth
    // 2. The bootstrap source - a user defined source, that in theory is more up to date than a backup
    // 3. The file persistence source - a local backup that is likely out of date, but better than nothing
    // The LeftPrioritySource will always ensure that the left hand source is respected, but may initially hydrate with
    // the right hand source first. So we have these cases here
    // If the file backup loads successfully, we hydrate the SDK immediately. We don't stop either of the other two calls
    // If the bootstrap source loads successfully before the API, we hydrate with that, but still wait for the API, discarding the file load
    // If the API source loads successfully, we hydrate with that and ignore the other two
    const startupDataSource = new LeftPrioritySource(
        apiDataSource,
        new LeftPrioritySource(
            bootstrapSource,
            filePersistence
        )
    );

    const engine = new Engine();
    const dataSink = new FanOutDataSink(engine, filePersistence);

    const driver = new PollingDriver(
        startupDataSource,
        apiDataSource,
        dataSink,
        new PollingRefreshPolicy(500),
    );
    driver.start();


    setInterval(() => {
        const isEnabled = engine.isEnabled("test-feature", { userId: "user123" });
        console.log(`Feature 'test-feature' enabled for user123: ${isEnabled}`);
    }, 1000);
}


main().catch(err => {
    process.exit(1);
});
