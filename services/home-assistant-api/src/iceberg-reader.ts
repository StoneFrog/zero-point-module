import { DuckDBInstance, type DuckDBValue } from '@duckdb/node-api';

import type { LakeSettings } from './settings.js';
import type { EnergyWindow, EnergyWindowReader, EnergyWindowRequest } from './types.js';

interface QueryResult {
  getRowObjectsJson(): Array<Record<string, unknown>>;
}

interface DuckDbConnection {
  run(statement: string, values?: DuckDBValue[]): Promise<unknown>;
  runAndReadAll(statement: string, values: DuckDBValue[]): Promise<QueryResult>;
}

function attachSqlLiteral(value: string): string {
  // DuckDB accepts bound parameters for SET, but not in ATTACH's database
  // position. Escape the one interpolated value required to attach the REST
  // catalog; credentials are always passed as bound SET parameters below.
  return value.replaceAll("'", "''");
}

function valueAsString(row: Record<string, unknown>, column: string): string {
  const value = row[column];
  if (typeof value !== 'string') {
    throw new Error(`Iceberg returned a non-string ${column}`);
  }
  return value;
}

function valueAsNumber(row: Record<string, unknown>, column: string): number {
  const value = row[column];
  if (typeof value !== 'number') {
    throw new Error(`Iceberg returned a non-numeric ${column}`);
  }
  return value;
}

export class DuckDbIcebergWindowReader implements EnergyWindowReader {
  constructor(private readonly connection: DuckDbConnection) {}

  static async create(settings: LakeSettings): Promise<DuckDbIcebergWindowReader> {
    const instance = await DuckDBInstance.create(':memory:');
    const connection = await instance.connect();
    const s3Endpoint = settings.s3Endpoint.replace(/^https?:\/\//, '');
    const s3UseSsl = settings.s3Endpoint.startsWith('https://');

    await connection.run('INSTALL httpfs');
    await connection.run('LOAD httpfs');
    await connection.run('INSTALL iceberg');
    await connection.run('LOAD iceberg');
    await connection.run('SET s3_endpoint = ?', [s3Endpoint]);
    await connection.run('SET s3_access_key_id = ?', [settings.minioRootUser]);
    await connection.run('SET s3_secret_access_key = ?', [settings.minioRootPassword]);
    await connection.run('SET s3_region = ?', [settings.s3Region]);
    await connection.run(`SET s3_use_ssl = ${s3UseSsl}`);
    await connection.run("SET s3_url_style = 'path'");
    await connection.run(
      `ATTACH '' AS lake (TYPE ICEBERG, ENDPOINT '${attachSqlLiteral(
        settings.catalogUri
      )}', AUTHORIZATION_TYPE 'none')`
    );

    return new DuckDbIcebergWindowReader(connection);
  }

  async getWindow({
    deliveryDate,
    biddingZone,
    durationHours
  }: EnergyWindowRequest): Promise<EnergyWindow | undefined> {
    const reader = await this.connection.runAndReadAll(
      `SELECT
         delivery_date::VARCHAR AS delivery_date,
         bidding_zone,
         window_hours AS duration_hours,
         strftime(window_start_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS window_start_utc,
         strftime(window_end_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS window_end_utc,
         avg_price_eur_per_mwh AS average_price_eur_per_mwh,
         strftime(computed_at_utc AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS computed_at_utc
       FROM lake.energy.prices_cheapest_windows
       WHERE delivery_date = ?::DATE
         AND bidding_zone = ?
         AND window_hours = ?
       LIMIT 1`,
      [deliveryDate, biddingZone, durationHours]
    );
    const rows = reader.getRowObjectsJson();

    if (rows.length === 0) {
      return undefined;
    }
    const row = rows[0];
    const energyWindow: EnergyWindow = {
      deliveryDate: valueAsString(row, 'delivery_date'),
      biddingZone: valueAsString(row, 'bidding_zone'),
      durationHours: valueAsNumber(row, 'duration_hours'),
      windowStartUtc: valueAsString(row, 'window_start_utc'),
      windowEndUtc: valueAsString(row, 'window_end_utc'),
      averagePriceEurPerMwh: valueAsNumber(row, 'average_price_eur_per_mwh'),
      computedAtUtc: valueAsString(row, 'computed_at_utc')
    };
    return energyWindow;
  }
}
