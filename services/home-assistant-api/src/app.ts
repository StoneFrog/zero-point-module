import { timingSafeEqual } from 'node:crypto';

import express, { type Request } from 'express';

import type { EnergyWindow, EnergyWindowReader } from './types.js';

const supportedDurationHours = new Set([1, 2, 3, 4, 6, 8]);

interface CreateAppOptions {
  homeAssistantApiToken: string;
  reader: EnergyWindowReader;
}

function bearerToken(request: Request): string | undefined {
  const authorization = request.header('authorization');
  const match = authorization?.match(/^Bearer (.+)$/);
  return match?.[1];
}

function tokensMatch(actual: string | undefined, expected: string): boolean {
  if (actual === undefined) {
    return false;
  }

  const actualBuffer = Buffer.from(actual);
  const expectedBuffer = Buffer.from(expected);
  return actualBuffer.length === expectedBuffer.length && timingSafeEqual(actualBuffer, expectedBuffer);
}

function validDeliveryDate(value: string): boolean {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    return false;
  }
  return new Date(`${value}T00:00:00.000Z`).toISOString().slice(0, 10) === value;
}

function durationHours(value: unknown): number | undefined {
  if (typeof value !== 'string' || !/^\d+$/.test(value)) {
    return undefined;
  }

  const duration = Number(value);
  return supportedDurationHours.has(duration) ? duration : undefined;
}

function responseBody(window: EnergyWindow): Record<string, string | number> {
  return {
    contract_version: 'v1',
    delivery_date: window.deliveryDate,
    bidding_zone: window.biddingZone,
    duration_hours: window.durationHours,
    window_start_utc: window.windowStartUtc,
    window_end_utc: window.windowEndUtc,
    average_price_eur_per_mwh: window.averagePriceEurPerMwh,
    computed_at_utc: window.computedAtUtc
  };
}

export function createApp({ homeAssistantApiToken, reader }: CreateAppOptions) {
  const app = express();

  app.get('/health', (_request, response) => {
    response.json({ status: 'ok' });
  });

  app.get('/v1/energy-windows/:biddingZone/:deliveryDate', async (request, response) => {
    if (!tokensMatch(bearerToken(request), homeAssistantApiToken)) {
      response.set('WWW-Authenticate', 'Bearer').status(401).json({ error: 'unauthorized' });
      return;
    }

    const deliveryDate = request.params.deliveryDate;
    if (!validDeliveryDate(deliveryDate)) {
      response.status(400).json({
        error: 'delivery_date must be an ISO 8601 calendar date (YYYY-MM-DD)'
      });
      return;
    }

    const duration = durationHours(request.query.duration_hours);
    if (duration === undefined) {
      response.status(400).json({
        error: 'duration_hours must be one of 1, 2, 3, 4, 6, 8'
      });
      return;
    }

    const window = await reader.getWindow({
      deliveryDate,
      biddingZone: request.params.biddingZone,
      durationHours: duration
    });
    if (!window) {
      response.status(404).json({ error: 'energy window not found' });
      return;
    }

    response.json(responseBody(window));
  });

  return app;
}
