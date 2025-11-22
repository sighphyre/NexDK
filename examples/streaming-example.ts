import { DataSource, Snapshot, SseDeltaEventStream, StreamingDriver } from "../src";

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

class LoggingSink {
    async push(snapshot: Snapshot): Promise<void> {
        console.log("Received snapshot:", JSON.stringify(snapshot));
    }
}


async function main() {
    const initialDataSource = new DemoDataSource();
    const eventStream = new SseDeltaEventStream({
        url: "http://localhost:4242/api/client/streaming",
        headers: {
            "Authorization": "*:development.0e244a346fec7bca236182d59ffa232baa16c14c68acb2ec21b2c1d3",
        },
        appName: "demo-app",
        instanceId: "demo-instance",
    });
    const loggingSink = new LoggingSink();

    const streamingDriver = new StreamingDriver(initialDataSource, eventStream, loggingSink);

    await streamingDriver.start();
}

main().catch(err => {
    console.error("Error in streaming example:", err);
    process.exit(1);
});