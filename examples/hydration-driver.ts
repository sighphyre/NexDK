import {
    PollingRefreshPolicy,
    PollingDriver,
} from "../src";
import { DataSink, DataSource, Snapshot } from "../src/hydration/hydration-components";

class DemoDataSource implements DataSource {
    private version = 0;

    async pull(push: (snapshot: Snapshot) => Promise<void>): Promise<"success"> {
        this.version += 1;
        const snapshot: Snapshot = {
            features: [{
                name: "featureA",
                enabled: this.version % 2 === 0,

            }],
            segments: [{
                constraints: [],
                id: 1,
            }],
            version: this.version,
        };
        await push(snapshot);
        return "success";
    }
}

class LoggingSink implements DataSink {
    async push(snapshot: Snapshot): Promise<void> {
        console.log("Received snapshot:", JSON.stringify(snapshot, null, 2));
    }
}

async function main() {
    const source = new DemoDataSource();
    const sink = new LoggingSink();
    const refreshPolicy = new PollingRefreshPolicy(2_000);
    const driver = new PollingDriver(source, sink, refreshPolicy, 100);

    driver.start();
    console.log("Hydration driver started. Waiting for updates...\n");

    setTimeout(() => {
        driver.stop();
        console.log("Demo finished, driver stopped.");
    }, 7_000);
}

main().catch(err => {
    console.error("Example failed:", err);
    process.exit(1);
});
