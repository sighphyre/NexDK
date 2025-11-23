import { DriverState } from "../types/base-types";
import { HydrationDriver } from "../types/base-types";
import { DataSink } from "../types/base-types";
import { DataSource } from "../types/base-types";
import { RefreshPolicy } from "./refresh-policy";

class PollingEngine {
    private inflight: boolean = false;

    constructor(
        readonly source: DataSource,
        readonly sink: DataSink,
        readonly refreshPolicy: RefreshPolicy,
    ) { }

    async tick() {
        const now = new Date();
        if (!this.refreshPolicy.updateNeeded(now)) {
            return;
        }

        if (this.inflight) {
            return;
        }

        // a data source may choose to not return control immediately
        // and we don't want to fire many concurrent requests in that case
        this.inflight = true;
        const outcome = await this.source.pull(snapshot => this.sink.accept(snapshot));
        this.inflight = false;

        this.refreshPolicy.onResult(outcome);
    }
}

export class PollingDriver implements HydrationDriver {
    private engine: PollingEngine;
    private timer?: ReturnType<typeof setInterval>;
    private state: DriverState = "never-started";
    private hydrated: boolean = false;

    constructor(
        private startupSource: DataSource,
        private source: DataSource,
        private sink: DataSink,
        private refreshPolicy: RefreshPolicy,
        private intervalMs: number = 100,
    ) {
        this.engine = new PollingEngine(source, sink, refreshPolicy);
    }

    async start() {
        if (!this.hydrated) {
            await this.startupSource.pull(async (snapshot) => {
                await this.sink.accept(snapshot);
            });
            this.hydrated = true;
        }

        if (this.state === "running") return;
        if (this.state === "stopped") {
            throw new Error("Cannot start a stopped driver");
        }

        if (!this.timer) {
            this.timer = setInterval(() => {
                if (this.state !== "running") return;
                this.engine.tick().catch((err) => {
                    console.error("Hydration tick failed:", err);
                });
            }, this.intervalMs);
        }

        this.state = "running";
    }

    async pause(): Promise<void> {
        if (this.state !== "running") return;
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = undefined;
        }
        this.state = "paused";
    }

    async stop(): Promise<void> {
        if (this.state === "stopped") return;
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = undefined;
        }
        this.state = "stopped";
    }
}
