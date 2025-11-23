import { writeFileSync } from "fs";
import { DataSource, DataSink, RefreshOutcome } from "../types/base-types";
import { ApiClientFeatures } from "../types/domain-types";


export class FileBackup implements DataSource, DataSink {
    constructor(private filePath: string) { }

    accept(snapshot: ApiClientFeatures): Promise<void> {
        const fileContent = JSON.stringify(snapshot);

        writeFileSync(this.filePath, fileContent, { encoding: 'utf-8' });
        return Promise.resolve();

    }

    pull(push: (snapshot: ApiClientFeatures) => Promise<void>): Promise<RefreshOutcome> {
        try {
            const fileContent = require('fs').readFileSync(this.filePath, { encoding: 'utf-8' });
            const data = JSON.parse(fileContent);
            const snapshot: ApiClientFeatures = {
                features: data.features,
                segments: data.segments ?? [],
                version: data.version,
            };
            return push(snapshot).then(() => "success");
        } catch (err) {
            return Promise.resolve("source-failure");
        }
    }
}
