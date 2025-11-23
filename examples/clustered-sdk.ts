// Probably don't do this in production. Or do, I don't care, I'm not your dad.
// This puts together a proof of concept of a clustered SDK using the building blocks provided by the NexDK
// This isn't a perfect implementation, there's risk of both having multiple leaders and some period of time of having no leaders
// But practically that isn't a problem for an SDK, multiple leaders a period of wasteful polling, no leaders means no flag updates

import { ApiDataSource, DataSink, DataSource, FileBackup, PollingDriver, PollingRefreshPolicy, RefreshOutcome, ApiClientFeatures } from "../src";
import { randomUUID } from "crypto";
import { readLeader, renewIfLeader, stealLeadershipIfExpired } from "./terrible-ideas";


interface ClusterDataSourceOptions {
    leaderPath: string;
    leaseMs: number;
}

class ClusterDataSource implements DataSource {
    private readonly nodeId: string;
    private readonly leaderPath: string;
    private readonly leaseMs: number;

    constructor(
        private api: ApiDataSource,
        private file: FileBackup,
        options: ClusterDataSourceOptions,
    ) {
        this.nodeId = randomUUID();
        this.leaderPath = options.leaderPath;
        this.leaseMs = options.leaseMs;
    }

    async pull(push: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        const now = Date.now();
        const current = await readLeader(this.leaderPath);

        const hasValidLeader =
            !!current && current.leaseUntil > now;

        const someoneElseLeader =
            hasValidLeader && current!.nodeId !== this.nodeId;

        if (someoneElseLeader) {
            return this.file.pull(push);
        }

        let amLeader = false;

        if (hasValidLeader && current!.nodeId === this.nodeId) {
            amLeader = await renewIfLeader(this.leaderPath, this.nodeId, this.leaseMs);
        } else {
            const acquired = await stealLeadershipIfExpired(
                this.leaderPath,
                this.nodeId,
                this.leaseMs,
            );
            amLeader = acquired;
        }

        // The magic. The leader is keeping our file backup up to date, followers just read from it
        if (!amLeader) {
            return this.file.pull(push);
        }

        const apiOutcome = await this.api.pull(async (snapshot) => {
            await this.file.accept(snapshot);
            await push(snapshot);
        });

        if (apiOutcome === "success") {
            await renewIfLeader(this.leaderPath, this.nodeId, this.leaseMs);
            return apiOutcome;
        }

        return apiOutcome;
    }
}

class LoggingSink implements DataSink {
    async accept(snapshot: ApiClientFeatures): Promise<void> {
        console.log("Received snapshot");
    }
}

async function main() {
    const apiKey = "*:development.e0a591cf50d8bff42f852a89f1466a0cb5d2a457ac42385682640f08";
    const url = "https://sandbox.getunleash.io/enterprise/api/client/features";

    const apiDataSource = new ApiDataSource(
        url,
        apiKey,
    );

    const fileBackup = new FileBackup("/tmp/unleash-backup.json");

    const clusterSource = new ClusterDataSource(apiDataSource, fileBackup, {
        leaderPath: "/tmp/unleash-cluster-leader.json",
        leaseMs: 10_000,
    });

    const loggingSink = new LoggingSink();

    const pollingPolicy = new PollingRefreshPolicy(1000);

    const driver = new PollingDriver(
        clusterSource,
        clusterSource,
        loggingSink,
        pollingPolicy,
        100,
    );

    await driver.start();
}



main().catch(err => {
    process.exit(1);
});
