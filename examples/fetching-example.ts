import { Engine, FanOutDataSink, FileBackup, ApiDataSource, PollingDriver, PollingRefreshPolicy, SequentialDataSource } from "../src";

async function main() {
    const apiKey = "*:development.e0a591cf50d8bff42f852a89f1466a0cb5d2a457ac42385682640f08";
    const url = "https://sandbox.getunleash.io/enterprise/api/client/features";

    const filePersistence = new FileBackup("backup.json");
    const apiDataSource = new ApiDataSource(
        url,
        apiKey,
    );

    const startupDataSource = new SequentialDataSource(
        filePersistence,
        apiDataSource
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
