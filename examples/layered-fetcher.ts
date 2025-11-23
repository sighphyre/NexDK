// In this example we're going to be extra paranoid about how we fetch features from upstream
// we'll configure an exponential backoff strategy and jitter on our fetching approach
// we'll also setup our SDK so that if it can't fetch from it's primary source more than twice
// it'll automatically fall back to polling from a secondary source

import { ApiClientFeatures, ApiDataSource, BackoffRefreshPolicy, DataSink, DataSource, JitterRefreshPolicy, PollingDriver, PollingRefreshPolicy, RefreshOutcome } from "../src";


class LoggingSink implements DataSink {
    async accept(snapshot: ApiClientFeatures): Promise<void> {
        console.log("Received snapshot");
    }
}

class FailoverDatasource implements DataSource {
    private failedOver: boolean = false;
    private currentFailures: number = 0;
    constructor(private main: DataSource, private fallback: DataSource, private maxFailures: number) { }

    async pull(accept: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        if (!this.failedOver) {
            const result = await this.main.pull(accept)
            if (result === "source-failure") {
                this.currentFailures += 1;
                if (this.currentFailures >= this.maxFailures) {
                    console.warn("FailoverDatasource: switching to fallback source due to repeated failures");
                    this.failedOver = true;
                }
            }
            return result;
        } else {
            return this.fallback.pull(accept);
        }
    }
}

async function main() {

    const apiKey = "*:development.e0a591cf50d8bff42f852a89f1466a0cb5d2a457ac42385682640f08";
    const url = "https://sandbox.getunleash.io/enterprise/api/client/features";

    const apiDataSource = new ApiDataSource(
        url,
        apiKey
    );

    const secondaryApiDataSource = new ApiDataSource(
        url,
        apiKey
    );

    const failoverSource = new FailoverDatasource(apiDataSource, secondaryApiDataSource, 2);

    //fetch every second
    const pollingPolicy = new PollingRefreshPolicy(1000);

    // add 5% jitter to the polling interval to avoid thundering herd issues
    const jitteredPolicy = new JitterRefreshPolicy(pollingPolicy, {
        jitterFactor: 0.05,
    });

    // setup a backoff policy. If we get errored, we'll exponentially backoff
    // our base delay is 500ms, standard errors will result in doubling that delay,
    // explicit 429s from upstream  will double that effect. We won't backoff more than 10s
    const backoffPolicy = new BackoffRefreshPolicy(jitteredPolicy, {
        baseDelayMs: 500,
        maxDelayMs: 10000,
    });


    const driver = new PollingDriver(
        apiDataSource,
        failoverSource,
        new LoggingSink(),
        backoffPolicy,
    );
    driver.start();
}

main().catch(err => {
    process.exit(1);
});
