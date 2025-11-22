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

export interface RefreshPolicy {
    nextUpdate(): Date;
    updateNeeded(now: Date): boolean;
    onResult(result: RefreshOutcome): void;
}

interface HydrationDriver {
    start(): Promise<void>;
    stop(): Promise<void>;
}

export class PollingDriver implements HydrationDriver {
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

    async start() {
        if (this.timer) {
            return;
        }

        this.timer = setInterval(() => {
            this.engine.tick().catch(err => {
                console.error("Hydration tick failed:", err);
            });
        }, this.intervalMs);
    }

    async stop() {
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

// Write to all child data sinks, returning control when all are done
export class FanOutDataSink implements DataSink {
    private sinks: DataSink[];

    constructor(...sinks: DataSink[]) {
        this.sinks = sinks;
    }

    async push(snapshot: Snapshot): Promise<void> {
        const promises = this.sinks.map(s => s.push(snapshot));
        await Promise.allSettled(promises);
    }
}

// a data source that unions N child data sources, when data is requested, we try to fetch all at the same time,
// as soon as anyone of those returns a successful result we return it to the caller, dropping the others in flight
export class UnionDataSource implements DataSource {
    private sources: DataSource[];
    constructor(...sources: DataSource[]) {
        this.sources = sources;
    }

    async pull(): Promise<RefreshResult> {
        return new Promise<RefreshResult>((resolve, reject) => {
            let settled = false;
            let pending = this.sources.length;
            for (const source of this.sources) {
                source.pull().then(result => {
                    if (settled) {
                        return;
                    }
                    if (result.outcome === "success") {
                        settled = true;
                        resolve(result);
                    } else {
                        pending -= 1;
                        if (pending === 0) {
                            settled = true;
                            resolve(result); // return the last result, even if it's a failure
                        }
                    }
                }).catch(err => {
                    pending -= 1;
                    if (pending === 0 && !settled) {
                        settled = true;
                        reject(err);
                    }
                });
            }
        });
    }
}

export interface BackoffOptions {
    baseDelayMs: number;
    maxDelayMs: number;
}

export class BackoffRefreshPolicy implements RefreshPolicy {
    private backoffUntil?: Date;
    private consecutiveFailures = 0;

    constructor(
        private readonly inner: RefreshPolicy,
        private readonly options: BackoffOptions,
    ) { }

    nextUpdate(): Date {
        const baseNext = this.inner.nextUpdate();
        if (!this.backoffUntil) {
            return baseNext;
        }
        return this.backoffUntil > baseNext ? this.backoffUntil : baseNext;
    }

    updateNeeded(now: Date): boolean {
        if (this.backoffUntil && now < this.backoffUntil) {
            return false;
        }
        return this.inner.updateNeeded(now);
    }

    onResult(outcome: RefreshOutcome): void {
        const { baseDelayMs, maxDelayMs } = this.options;

        if (outcome === "success" || outcome === "not-modified") {
            this.consecutiveFailures = 0;
            this.backoffUntil = undefined;
        } else {
            this.consecutiveFailures += 1;

            let severityFactor = 1;
            switch (outcome) {
                case "rate-limited":
                    severityFactor = 2;
                    break;
                case "config-failure":
                    severityFactor = 4;
                    break;
                case "source-failure":
                default:
                    severityFactor = 1;
                    break;
            }

            const exponent = Math.max(0, this.consecutiveFailures - 1);
            const rawDelay =
                baseDelayMs * severityFactor * Math.pow(2, exponent);
            const cappedDelay = Math.min(rawDelay, maxDelayMs);

            this.backoffUntil = new Date(Date.now() + cappedDelay);
        }

        this.inner.onResult(outcome);
    }
}

export interface JitterOptions {
    jitterFactor: number;
}

export class JitterRefreshPolicy implements RefreshPolicy {
    private jitteredNext?: Date;

    constructor(
        private readonly inner: RefreshPolicy,
        private readonly options: JitterOptions,
    ) { }

    nextUpdate(): Date {
        if (this.jitteredNext) {
            return this.jitteredNext;
        }
        return this.inner.nextUpdate();
    }

    updateNeeded(now: Date): boolean {
        const next = this.nextUpdate();
        return now >= next;
    }

    onResult(outcome: RefreshOutcome): void {
        this.inner.onResult(outcome);

        const { jitterFactor } = this.options;

        // If jitter disabled, just mirror inner's schedule.
        // You probably don't want to be here but it's nice to be safe
        if (jitterFactor <= 0) {
            this.jitteredNext = this.inner.nextUpdate();
            return;
        }

        const baseNext = this.inner.nextUpdate();
        const now = new Date();
        const intervalMs = baseNext.getTime() - now.getTime();

        if (intervalMs <= 0) {
            this.jitteredNext = baseNext;
            return;
        }

        // Compute +/- jitterFactor * intervalMs
        const range = intervalMs * jitterFactor;
        const delta = (Math.random() * 2 - 1) * range;
        this.jitteredNext = new Date(baseNext.getTime() + delta);
    }
}
