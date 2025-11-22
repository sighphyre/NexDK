import {
    DataSink,
    DataSource,
    HydrationDriver,
    PollingRefreshPolicy,
    RefreshResult,
    Snapshot,
} from "../src";

class DemoDataSource implements DataSource {
    private version = 0;

    async pull(): Promise<RefreshResult> {
        this.version += 1;

        if (this.version % 2 === 0) {
            return { outcome: "not-modified" };
        }

        const snapshot: Snapshot = {
            features: {
                "demo-toggle": {
                    enabled: true,
                    variant: "blue",
                },
            },
            segments: {},
            version: this.version,
        };

        return {
            outcome: "success",
            snapshot,
            etag: `demo-${this.version}`,
        };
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
    const driver = new HydrationDriver(source, sink, refreshPolicy, 500);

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
