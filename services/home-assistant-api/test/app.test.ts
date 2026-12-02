import request from 'supertest';
import { describe, expect, it } from 'vitest';

import { createApp } from '../src/app.js';
import type {
  EnergyWindow,
  EnergyWindowReader,
  EnergyWindowRequest
} from '../src/types.js';

const homeAssistantApiToken = 'home-assistant-test-token';
const window: EnergyWindow = {
  deliveryDate: '2026-05-04',
  biddingZone: 'PL',
  durationHours: 2,
  windowStartUtc: '2026-05-04T01:00:00Z',
  windowEndUtc: '2026-05-04T03:00:00Z',
  averagePriceEurPerMwh: 42.5,
  computedAtUtc: '2026-05-03T13:00:00Z'
};

class StubEnergyWindowReader implements EnergyWindowReader {
  public readonly requests: EnergyWindowRequest[] = [];

  constructor(private readonly result: EnergyWindow | undefined) {}

  async getWindow(input: EnergyWindowRequest) {
    this.requests.push(input);
    return this.result;
  }
}

function authorizedRequest(reader: EnergyWindowReader) {
  return request(createApp({ homeAssistantApiToken, reader })).get(
    '/v1/energy-windows/PL/2026-05-04?duration_hours=2'
  ).set('Authorization', `Bearer ${homeAssistantApiToken}`);
}

describe('GET /v1/energy-windows/:biddingZone/:deliveryDate', () => {
  it('returns the versioned Home Assistant contract', async () => {
    const reader = new StubEnergyWindowReader(window);

    const response = await authorizedRequest(reader);

    expect(response.status).toBe(200);
    expect(response.body).toEqual({
      contract_version: 'v1',
      delivery_date: '2026-05-04',
      bidding_zone: 'PL',
      duration_hours: 2,
      window_start_utc: '2026-05-04T01:00:00Z',
      window_end_utc: '2026-05-04T03:00:00Z',
      average_price_eur_per_mwh: 42.5,
      computed_at_utc: '2026-05-03T13:00:00Z'
    });
    expect(reader.requests).toEqual([
      { deliveryDate: '2026-05-04', biddingZone: 'PL', durationHours: 2 }
    ]);
  });

  it('rejects requests that are not authenticated as Home Assistant', async () => {
    const reader = new StubEnergyWindowReader(window);
    const app = createApp({ homeAssistantApiToken, reader });

    const response = await request(app)
      .get('/v1/energy-windows/PL/2026-05-04?duration_hours=2')
      .set('Authorization', 'Bearer incorrect-token');

    expect(response.status).toBe(401);
    expect(reader.requests).toEqual([]);
  });

  it('explains an invalid delivery date before querying gold', async () => {
    const reader = new StubEnergyWindowReader(window);
    const app = createApp({ homeAssistantApiToken, reader });

    const response = await request(app)
      .get('/v1/energy-windows/PL/not-a-date?duration_hours=25')
      .set('Authorization', `Bearer ${homeAssistantApiToken}`);

    expect(response.status).toBe(400);
    expect(response.body).toEqual({
      error: 'delivery_date must be an ISO 8601 calendar date (YYYY-MM-DD)'
    });
    expect(reader.requests).toEqual([]);
  });

  it('explains an invalid duration before querying gold', async () => {
    const reader = new StubEnergyWindowReader(window);
    const app = createApp({ homeAssistantApiToken, reader });

    const response = await request(app)
      .get('/v1/energy-windows/PL/2026-05-04?duration_hours=5')
      .set('Authorization', `Bearer ${homeAssistantApiToken}`);

    expect(response.status).toBe(400);
    expect(response.body).toEqual({
      error: 'duration_hours must be one of 1, 2, 3, 4, 6, 8'
    });
    expect(reader.requests).toEqual([]);
  });

  it('returns not found when gold has no matching window', async () => {
    const reader = new StubEnergyWindowReader(undefined);

    const response = await authorizedRequest(reader);

    expect(response.status).toBe(404);
  });
});
