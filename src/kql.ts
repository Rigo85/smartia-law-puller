/*
* ===============================================================================
* File Name          : kql.ts
* Creation Date      : 2025-10-24
* Last Modified      : 2025-10-24
* Version            : 1.0.0
* License            : 
* Author             : Rigoberto L. Salgado Reyes
* Contact            : rlsalgado2006@gmail.com
* ===============================================================================
*/
import { ClientSecretCredential, DefaultAzureCredential } from "@azure/identity";
import { Durations, LogsQueryClient, LogsQueryResultStatus, type LogsTable } from "@azure/monitor-query-logs";
import pino from "pino";
import { LawQueryRow } from "(src)/Headers";
import "dotenv/config";

const log = pino({level: process.env.LOG_LEVEL || "info"});
const rfcHost = process.env.RFC_HOST || "azure-law";

function getCredential() {
	const {AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_CLIENT_SECRET} = process.env;
	if (AZURE_TENANT_ID && AZURE_CLIENT_ID && AZURE_CLIENT_SECRET) {
		return new ClientSecretCredential(AZURE_TENANT_ID, AZURE_CLIENT_ID, AZURE_CLIENT_SECRET);
	}
	return new DefaultAzureCredential();
}

export class LawClient {
	private client?: LogsQueryClient;

	constructor(private workspaceId: string) {
		try {
			this.client = new LogsQueryClient(getCredential());
			log.info("Initialized LawClient");
		} catch (error) {
			log.error(error, "Failed to initialize LawClient");
		}
	}

	buildAcaQuery(sinceIso: string) {
		return `
let start0 = todatetime("${sinceIso}");
let start  = start0 - 2m;

union withsource=Table isfuzzy=true
// ACA
  ContainerAppConsoleLogs_CL, ContainerAppSystemLogs_CL,
  ContainerAppConsoleLogs,    ContainerAppSystemLogs,
// ACI
  ContainerInstanceLog_CL,   ContainerEvent_CL,
  ContainerInstanceLog,      ContainerEvent,
// APP SERVICE (Web App)
  AppServiceConsoleLogs,
  AppServiceHTTPLogs
| where TimeGenerated >= start

// Normalize AppName across sources
| extend AppName = coalesce(
    column_ifexists("ContainerAppName_s", ""),
    column_ifexists("ContainerAppName", ""),
    column_ifexists("ContainerName_s", ""),
    column_ifexists("ContainerName", ""),
    extract(@"/sites/([^/]+)", 1, tostring(column_ifexists("_ResourceId","")))
)

// Normalize message across sources
| extend Msg0 = coalesce(
    column_ifexists("Log_s", ""),
    column_ifexists("RawData", ""),
    column_ifexists("Message", ""),
    column_ifexists("ResultDescription", "")
)

// For AppServiceHTTPLogs build a compact line (method uri status ip)
| extend Msg = iif(
    Table == "AppServiceHTTPLogs",
    strcat(
      tostring(column_ifexists("CsMethod","")), " ",
      tostring(column_ifexists("CsUriStem","")), " ",
      tostring(column_ifexists("ScStatus","")), " ip=",
      tostring(column_ifexists("CIp",""))
    ),
    Msg0
)

// Derive ProcId with fallback (ACA/ACI/AppService)
| extend ProcRaw = coalesce(
    column_ifexists("ReplicaName_s",""),
    column_ifexists("RevisionName_s",""),
    column_ifexists("ContainerName_s",""),
    column_ifexists("ContainerGroupName_s",""),
    substring(tostring(column_ifexists("ContainerId","")), 0, 12),
    tostring(column_ifexists("Host",""))
)
| extend ProcId0 = tostring(ProcRaw)
| extend ProcId1 = replace_string(ProcId0, " ", "-")
| extend ProcId2 = iif(strlen(ProcId1) > 48, substring(ProcId1, 0, 48), ProcId1)
| extend ProcId  = iif(isempty(ProcId2), "-", ProcId2)

// RFC fields
| extend Hostname = "${rfcHost}",
         MsgId    = tostring(column_ifexists("_ItemId","")),
         TsRFC    = tostring(TimeGenerated),
         Pri      = "<14>",
         Ver      = "1"

// RFC5424 line
| extend Rfc5424 = strcat(Pri, Ver, " ", TsRFC, " ", Hostname, " ", AppName, " ", ProcId, " - - ", Msg)

| project TimeGenerated, Hostname, AppName, ProcId, Msg, Rfc5424
| order by TimeGenerated asc
`;
	}

	async querySince(sinceIso: string, timeoutMs = 45_000): Promise<LawQueryRow[]> {
		try {
			const q = this.buildAcaQuery(sinceIso);

			if (!this.client) {
				log.error("LogsQueryClient is not initialized");
				return [];
			}

			// 3er parámetro: timespan (como objeto con duration)
			// 4to parámetro: opciones (aquí usamos serverTimeoutInSeconds)
			const res = await this.client.queryWorkspace(
				this.workspaceId,
				q,
				{duration: Durations.twentyFourHours}, // el filtro real ya va en KQL; esto es "by contract"
				{serverTimeoutInSeconds: Math.ceil(timeoutMs / 1000)}
			);

			const tables: LogsTable[] =
				res.status === LogsQueryResultStatus.Success ? res.tables ?? [] : res.partialTables ?? [];

			if (res.status !== LogsQueryResultStatus.Success && res.partialError) {
				log.warn({error: res.partialError}, "Logs query returned partial results");
			}

			const rows: LawQueryRow[] = [];
			for (const table of tables) {
				const cols = (table.columnDescriptors ?? []).map((c) => c.name);

				for (const r of table.rows ?? []) {
					const obj: Record<string, any> = {};
					r.forEach((v, i) => {
						const k = cols[i] ?? `col_${i}`;
						obj[k] = v;
					});
					rows.push(obj as LawQueryRow);
				}
			}

			log.info({count: rows.length}, "KQL rows fetched");
			return rows;
		} catch (error) {
			log.error(error, "KQL query failed");
			return [];
		}
	}
}
