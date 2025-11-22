import { DataSource, RefreshOutcome, Snapshot } from "../hydration/hydration-components";

export class HttpDataSource implements DataSource {
    constructor(
        readonly url: string,
        readonly apiKey: string,
        readonly etag?: string,
    ) { }

    async pull(push: (snapshot: Snapshot) => Promise<void>): Promise<RefreshOutcome> {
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
            await push(snapshot);
            return "success";
        }

        if (response.status === 304) {
            return "not-modified";
        }

        if (response.status === 429) {
            return "rate-limited";
        }

        if (response.status >= 400 && response.status < 500) {
            return "config-failure";
        }

        return "source-failure";
    }
}
