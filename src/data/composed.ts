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

// Attempts to apply a pair of sources to a data sink, prioritizing the left source
// If the left source completes first, the right source will be discarded
// If the right source completes first, its data will be applied, but we'll still wait for the left source to complete
export class LeftPrioritySource implements DataSource {
    constructor(
        private readonly leftSource: DataSource,
        private readonly rightSource: DataSource,
    ) { }

    async pull(outerAccept: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        let leftOutcome: RefreshOutcome | undefined;
        let rightOutcome: RefreshOutcome | undefined;

        let leftApplied = false;

        const leftApply = async (apiClientFeatures: ApiClientFeatures) => {
            leftApplied = true;
            await outerAccept(apiClientFeatures);
        };

        const leftPromise = this.leftSource
            .pull(leftApply)
            .then(o => { leftOutcome = o; })
            .catch(err => {
                if (!leftOutcome) {
                    leftOutcome = "source-failure";
                }
            });

        const rightApply = async (apiClientFeatures: ApiClientFeatures) => {
            if (leftApplied) {
                return;
            }
            await outerAccept(apiClientFeatures);
        };

        const rightPromise = this.rightSource
            .pull(rightApply)
            .then(o => { rightOutcome = o; })
            .catch(err => {
                if (!rightOutcome) {
                    rightOutcome = "source-failure";
                }
            });

        await Promise.allSettled([leftPromise, rightPromise]);

        if (leftOutcome === "success" || leftOutcome === "not-modified" || rightOutcome === "success") {
            return "success";
        }

        // The only important failure is the left one, as that is the prioritized source
        if (leftOutcome) return leftOutcome;
        if (rightOutcome) return rightOutcome;

        // Neither source produced an outcome, this is a failure
        return "source-failure";
    }
}