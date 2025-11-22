import { Engine, FanOutDataSink, FileBackup, HttpDataSource, HydrationDriver, PollingDriver, PollingRefreshPolicy, SequentialDataSource } from "../src";

async function main() {
    const filePersistence = new FileBackup("backup.json");
    const apiDataSource = new HttpDataSource(
        "http://localhost:4242/api/client/features",
        "*:development.0e244a346fec7bca236182d59ffa232baa16c14c68acb2ec21b2c1d3"
    );

    const startupDataSource = new SequentialDataSource(
        filePersistence,
        apiDataSource
    );

    const engine = new Engine();
    const dataSink = new FanOutDataSink(engine, filePersistence);

    const driver = new PollingDriver(
        startupDataSource,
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
