/*
* ===============================================================================
* File Name          : server.ts
* Creation Date      : 2025-10-24
* Last Modified      : 2025-10-24
* Version            : 1.0.0
* License            : 
* Author             : Rigoberto L. Salgado Reyes
* Contact            : rlsalgado2006@gmail.com
* ===============================================================================
*/
import { createHash } from "crypto";
import pino from "pino";
import { LawClient } from "./kql.js";
import { SyslogTcpClient } from "./syslog.js";
import { RedisStore } from "./redisStore.js";
import "dotenv/config";

const log = pino({level: process.env.LOG_LEVEL || "info"});

const {
	LAW_WORKSPACE_ID,
	SYSLOG_HOST = "172.206.27.86",
	SYSLOG_PORT = "8000",
	REDIS_URL = "redis://redis:6379",
	POLL_INTERVAL_MS = "60000",
	LOOKBACK_SEC = "120",
	OVERLAP_SEC = "10",
	TS_KEY = "aca"
} = process.env;

// TODO: la Query API tiene límites de tasa; si ves 429, sube POLL_INTERVAL_MS o reduce tablas/columnas.

if (!LAW_WORKSPACE_ID) {
	throw new Error("LAW_WORKSPACE_ID is required");
}

const law = new LawClient(LAW_WORKSPACE_ID);
const syslog = new SyslogTcpClient(SYSLOG_HOST, Number(SYSLOG_PORT));
const store = new RedisStore(REDIS_URL);

function isoNowMinus(seconds: number) {
	return new Date(Date.now() - seconds * 1000).toISOString();
}

async function loop() {
	const key = TS_KEY; // un único stream ACA (console+system)
	// lee checkpoint y aplica lookback+overlap
	const lastTs = await store.getLastTs(key);
	const startIso = lastTs
		? new Date(Math.max(Date.parse(lastTs) - Number(OVERLAP_SEC) * 1000, 0)).toISOString()
		: isoNowMinus(Number(LOOKBACK_SEC));

	try {
		const rows = await law.querySince(startIso);

		let maxIso = startIso;
		const batch = [];
		for (const r of rows) {
			const tg = r.TimeGenerated;                // ISO
			if (tg && tg > maxIso) maxIso = tg;

			// id estable para dedupe: hash SHA-256 truncado a 32 chars (128 bits)
			const id = createHash("sha256")
				.update(`${r.AppName}|${r.ProcId}|${tg}|${r.Msg}`)
				.digest("hex")
				.slice(0, 32);
			const seen = await store.wasSeen(id);
			if (seen) continue;

			batch.push(r);
		}

		if (batch?.length) {
			await syslog.sendBatch(batch);
			log.info({count: batch.length}, "Forwarded to syslog");
			// log.info(JSON.stringify(batch));
		} else {
			log.warn("No new rows");
		}

		// checkpoint
		if (maxIso > startIso) {
			await store.setLastTs(key, maxIso);
		}
	} catch (err: any) {
		log.error({err}, "Puller error");
	}
}

async function main() {
	const interval = Number(POLL_INTERVAL_MS);
	await loop();
	setInterval(loop, interval);
}

main().catch(err => {
	log.fatal({err}, "Fatal");
	process.exit(1);
});

const stop = async () => {
	try {
		log.info("Shutting down...");
		await store.close();
	} finally {
		process.exit(0);
	}
};
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
