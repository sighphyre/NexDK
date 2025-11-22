export type Snapshot = {
    features: Record<string, any>;
    segments: Record<string, any>;
    version: number;
}

export interface DataSource {
    pull(): Promise<RefreshResult>;
}

export interface DataSink {
    push(snapshot: Snapshot): Promise<void>;
}


export type RefreshOutcome = "success" | "source-failure" | "config-failure" | "rate-limited" | "not-modified";

export type RefreshResult = SuccessResult | FailureResult | ConfigFailureResult | RateLimited | NotModified;

type SuccessResult = {
    outcome: "success"
    snapshot: Snapshot;
    etag: string;
}

type FailureResult = {
    outcome: "source-failure"
    error: Error;
}

type ConfigFailureResult = {
    outcome: "config-failure"
    error: Error;
}

type RateLimited = {
    outcome: "rate-limited"
}

type NotModified = {
    outcome: "not-modified"
}

type HydrationState = {
    lastAttempt: Date;
}

export interface RefreshPolicy {
    nextUpdate(): Date;
    updateNeeded(now: Date): boolean;
    onResult(result: RefreshOutcome): void;
}

export class HydrationDriver {
    private engine: HydrationEngine;
    private timer?: ReturnType<typeof setInterval>;

    constructor(
        source: DataSource,
        sink: DataSink,
        refreshPolicy: RefreshPolicy,
        private intervalMs: number,
    ) {
        this.engine = new HydrationEngine(source, sink, refreshPolicy);
    }

    start() {
        if (this.timer) {
            return;
        }

        this.timer = setInterval(() => {
            this.engine.tick().catch(err => {
                console.error("Hydration tick failed:", err);
            });
        }, this.intervalMs);
    }

    stop() {
        if (!this.timer) {
            return;
        }
        clearInterval(this.timer);
        this.timer = undefined;
    }
}

class HydrationEngine {
    constructor(readonly source: DataSource, readonly sink: DataSink, readonly refreshPolicy: RefreshPolicy) { }

    async tick() {
        const now = new Date();
        if (this.refreshPolicy.updateNeeded(now)) {
            const result = await this.source.pull();
            this.refreshPolicy.onResult(result.outcome);
            if (result.outcome === "success") {
                await this.sink.push(result.snapshot);
            }
        }
    }
}

//bare bones implementation, we just use standard fetch to pull from the Unleash URL
export class HttpDataSource implements DataSource {
    constructor(readonly url: string, readonly apiKey: string, readonly etag?: string) { }

    async pull(): Promise<RefreshResult> {
        const headers: Record<string, string> = {
            "Authorization": this.apiKey,
            "Accept": "application/json",
        };
        if (this.etag) {
            headers["If-None-Match"] = this.etag;
        }
        const response = await fetch(this.url, { headers });
        if (response.status === 200) {
            const data = await response.json();
            const newEtag = response.headers.get("ETag") || "";
            const snapshot: Snapshot = {
                features: data.features,
                segments: data.segments,
                version: data.version,
            };
            return {
                outcome: "success",
                snapshot,
                etag: newEtag,
            };
        } else if (response.status === 304) {
            return {
                outcome: "not-modified",
            };
        } else if (response.status === 429) {
            return {
                outcome: "rate-limited",
            };
        } else if (response.status >= 400 && response.status < 500) {
            return {
                outcome: "config-failure",
                error: new Error(`Client error: ${response.status}`),
            };
        } else {
            return {
                outcome: "source-failure",
                error: new Error(`Server error: ${response.status}`),
            };
        }
    }
}

export class PollingRefreshPolicy implements RefreshPolicy {
    private intervalMs: number;
    private nextUpdateTime: Date;

    constructor(intervalMs: number) {
        this.intervalMs = intervalMs;
        this.nextUpdateTime = new Date(Date.now() + this.intervalMs);
    }

    nextUpdate(): Date {
        return this.nextUpdateTime;
    }

    updateNeeded(now: Date): boolean {
        return now >= this.nextUpdateTime;
    }

    onResult(result: RefreshOutcome): void {
        this.nextUpdateTime = new Date(Date.now() + this.intervalMs);
    }
}
