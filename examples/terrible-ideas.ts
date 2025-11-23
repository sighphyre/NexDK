// This is the world's dodgiest distributed consensus algorithm for leader election
// Do not use this in production. Ever.
// This is just a tool to demonstrate a clustered SDK config

import { promises as fs } from "fs";


interface LeaderFile {
    nodeId: string;
    leaseUntil: number;
}

export const readLeader = async (leaderPath: string): Promise<LeaderFile | null> => {
    try {
        const raw = await fs.readFile(leaderPath, "utf8");
        return JSON.parse(raw) as LeaderFile;
    } catch (err: any) {
        if (err.code === "ENOENT") return null;
        throw err;
    }
}

export const writeLeader = async (leaderPath: string, lf: LeaderFile): Promise<void> => {
    const tmp = leaderPath + ".tmp";
    await fs.writeFile(tmp, JSON.stringify(lf), "utf8");
    await fs.rename(tmp, leaderPath);
}

export const tryCreateLeaderFile = async (
    leaderPath: string,
    nodeId: string,
    leaseMs: number,
): Promise<boolean> => {
    const now = Date.now();
    const leaseUntil = now + leaseMs;

    try {
        const handle = await fs.open(leaderPath, "wx");
        await handle.writeFile(JSON.stringify({ nodeId, leaseUntil }), "utf8");
        await handle.close();
        return true;
    } catch (err: any) {
        if (err.code === "EEXIST") {
            return false;
        }
        throw err;
    }
}

export const stealLeadershipIfExpired = async (
    leaderPath: string,
    nodeId: string,
    leaseMs: number,
): Promise<boolean> => {
    const current = await readLeader(leaderPath);
    const now = Date.now();

    if (current && current.leaseUntil > now && current.nodeId !== nodeId) {
        return false;
    }

    try {
        await fs.unlink(leaderPath);
    } catch (err: any) {
        if (err.code !== "ENOENT") {
            // non-fatal; someone else is probably messing around with it, just let it be
        }
    }

    return tryCreateLeaderFile(leaderPath, nodeId, leaseMs);
}

export const renewIfLeader = async (
    leaderPath: string,
    nodeId: string,
    leaseMs: number,
): Promise<boolean> => {
    const current = await readLeader(leaderPath);
    if (!current || current.nodeId !== nodeId) {
        return false;
    }

    const now = Date.now();
    const leaseUntil = now + leaseMs;
    await writeLeader(leaderPath, { nodeId, leaseUntil });
    return true;
}