import { ApiClientFeatures } from "../types/domain-types";
import { RefreshOutcome } from "../types/base-types";
import { DataSink } from "../types/base-types";
import { DataSource } from "../types/base-types";


// Write to all child data sinks, returning control when all are finished but not necessarily successfully
export class FanOutDataSink implements DataSink {
    private sinks: DataSink[];

    constructor(...sinks: DataSink[]) {
        this.sinks = sinks;
    }

    async accept(snapshot: ApiClientFeatures): Promise<void> {
        const promises = this.sinks.map(s => s.accept(snapshot));
        await Promise.allSettled(promises);
    }
}

// a data source that unions N child data sources, when data is requested, we try to fetch all at the same time,
// as soon as anyone of those returns a success, we return that result, otherwise we wait for all to fail and return the last failure
export class UnionDataSource implements DataSource {
    private sources: DataSource[];
    constructor(...sources: DataSource[]) {
        this.sources = sources;
    }

    async pull(push: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        return new Promise<RefreshOutcome>((resolve, reject) => {
            let settled = false;
            let pending = this.sources.length;
            for (const source of this.sources) {
                source.pull(push).then(result => {
                    if (settled) {
                        return;
                    }
                    if (result === "success" || result === "not-modified") {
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


// this data source immediately hydrates the sink with the first data source
// then with the second data source. Intended for cases where the first
// data source is fast and cheap but the second is more correct
export class SequentialDataSource implements DataSource {
    constructor(
        private readonly firstSource: DataSource,
        private readonly secondSource: DataSource,
    ) { }

    async pull(outerPush: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        const firstOutcome = await this.firstSource.pull(outerPush);
        const secondOutcome = await this.secondSource.pull(outerPush);

        if (secondOutcome === "success" || secondOutcome === "not-modified") {
            return secondOutcome;
        }

        return firstOutcome;
    }
}

export class PriorityDataSource implements DataSource {
    constructor(
        private readonly bootstrapSource: DataSource,
        private readonly apiSource: DataSource,
    ) { }

    async pull(outerPush: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        let bootstrapOutcome: RefreshOutcome | undefined;
        let apiOutcome: RefreshOutcome | undefined;

        let apiApplied = false;

        const bootstrapPush = async (snapshot: ApiClientFeatures) => {
            if (apiApplied) {
                return;
            }
            await outerPush(snapshot);
        };

        // This is a domain decision: the API is the authoritative source, so if it
        // returns data, we overwrite bootstrapping
        const apiPush = async (snapshot: ApiClientFeatures) => {
            apiApplied = true;
            await outerPush(snapshot);
        };

        const bootstrapPromise = this.bootstrapSource
            .pull(bootstrapPush)
            .then(o => { bootstrapOutcome = o; })
            .catch(err => {
                if (!bootstrapOutcome) {
                    bootstrapOutcome = "source-failure";
                }
            });

        const apiPromise = this.apiSource
            .pull(apiPush)
            .then(o => { apiOutcome = o; })
            .catch(err => {
                if (!apiOutcome) {
                    apiOutcome = "source-failure";
                }
            });

        // This is a little hack so that we don't have to fight the promise API to death
        // if the API call has returned we don't actually have to wait for bootstrapping to complete
        // but it's also safe and cheap to do so since the caller isn't blocking anything else important going on
        // Ten bucks says Nuno has something more elegant off the top of his head
        await Promise.allSettled([bootstrapPromise, apiPromise]);

        if (apiOutcome === "success" || apiOutcome === "not-modified" || bootstrapOutcome === "success") {
            return "success";
        }

        // The only important failure is the API one, so from the caller's perspective that's what matters
        if (apiOutcome) return apiOutcome;
        if (bootstrapOutcome) return bootstrapOutcome;

        // Life is bad at this point. Nothing we tried has succeeded and we're all out of ideas.
        // Hopefully file backup does something. However, it's not this code's job to decide how to handle that failure
        // only to report that this data source has failed to hydrate successfully
        return "source-failure";
    }
}