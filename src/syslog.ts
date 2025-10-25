/*
* ===============================================================================
* File Name          : syslog.ts
* Creation Date      : 2025-10-24
* Last Modified      : 2025-10-24
* Version            : 1.0.0
* License            : 
* Author             : Rigoberto L. Salgado Reyes
* Contact            : rlsalgado2006@gmail.com
* ===============================================================================
*/
import net from "node:net";
import { LawQueryRow } from "(src)/Headers";

import pino from "pino";

const log = pino({level: process.env.LOG_LEVEL || "info"});
const MAX_MSG_LEN = 8192;

export class SyslogTcpClient {
	constructor(private host: string, private port: number) {}

	async sendBatch(records: LawQueryRow[]): Promise<void> {
		if (!records?.length) return;
		const chunkSize = 500;

		const chunks = [];
		for (let i = 0; i < records.length; i += chunkSize) {
			chunks.push(records.slice(i, i + chunkSize));
		}

		for (const chunk of chunks) {
			await this.sendOnce(chunk).catch(async (err: any) => {
				log.error(err, "Error sending syslog batch, retrying once...");
				// retry único con breve espera
				await new Promise(r => setTimeout(r, 500));
				return this.sendOnce(chunk);
			});
		}
	}

	private async sendOnce(records: LawQueryRow[]): Promise<void> {
		return new Promise<void>((resolve, reject) => {
			const socket = net.createConnection({host: this.host, port: this.port}, () => {
				try {
					for (const r of records) {
						const clean = (r.Rfc5424 ?? "").replace(/\r?\n/g, " ");
						// const body = clean.length > MAX_MSG_LEN
						// 	? clean.slice(0, MAX_MSG_LEN) + "...[truncated]"
						// 	: clean;
						const body = clean;
						const line = body + "\n";

						// log.info(`Sending syslog: '${line.trim()}'`);

						socket.write(line);
					}
					socket.end();
				} catch (e) {
					socket.destroy();
					reject(e);
				}
			});
			socket.on("close", () => resolve());
			socket.on("error", err => reject(err));
		});
	}
}
