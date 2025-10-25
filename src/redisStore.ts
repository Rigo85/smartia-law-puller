/*
* ===============================================================================
* File Name          : redisStore.ts
* Creation Date      : 2025-10-24
* Last Modified      : 2025-10-24
* Version            : 1.0.0
* License            : 
* Author             : Rigoberto L. Salgado Reyes
* Contact            : rlsalgado2006@gmail.com
* ===============================================================================
*/
import Redis from "ioredis";

export class RedisStore {
	private r: Redis;

	constructor(url: string) {
		this.r = new Redis(url);
	}

	async getLastTs(key: string): Promise<string | null> {
		return this.r.get(`law:lastTs:${key}`);
	}

	async setLastTs(key: string, iso: string): Promise<void> {
		await this.r.set(`law:lastTs:${key}`, iso);
	}

	// dedupe por _ItemId o hash del payload (TTL corto)
	async wasSeen(id: string): Promise<boolean> {
		const k = `law:seen:${id}`;
		const existed = await this.r.set(k, "1", "EX", 600, "NX"); // 10 minutos
		return existed === null; // null => ya existía
	}

	async close(): Promise<void> {
		await this.r.quit();
	}
}
