export interface EnergyWindow {
  deliveryDate: string;
  biddingZone: string;
  durationHours: number;
  windowStartUtc: string;
  windowEndUtc: string;
  averagePriceEurPerMwh: number;
  computedAtUtc: string;
}

export interface EnergyWindowRequest {
  deliveryDate: string;
  biddingZone: string;
  durationHours: number;
}

export interface EnergyWindowReader {
  getWindow(input: EnergyWindowRequest): Promise<EnergyWindow | undefined>;
}
