import { RefreshOutcome } from "../hydration/hydration-components";

export interface RefreshPolicy {
    nextUpdate(): Date;
    updateNeeded(now: Date): boolean;
    onResult(result: RefreshOutcome): void;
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
