import { addHours, format, isAfter, isBefore, parseISO } from 'date-fns';
import { MarketCatalogue } from 'src/bf-bm/model/marketCatalogue';

export function formatToCustomDateString(date: Date): string {
  return format(date, 'MM/dd/yyyy, hh:mm:ss a');
}

export function getSanitizedRedisUrl(redisUrl: string): string {
  return redisUrl.endsWith('/') ? redisUrl.slice(0, -1) : redisUrl;
}

export function chunkArray<T>(array: T[], size: number): T[][] {
  return Array.from({ length: Math.ceil(array.length / size) }, (_, i) =>
    array.slice(i * size, i * size + size)
  );
}

export function extractBfStreamStatusValues(snapshot: Record<string, any>): any[] {
  return Object.entries(snapshot)
    .filter(([key]) => key.startsWith("bf_"))
    .map(([, value]) => value);
}


export function filterMarketsWithinHoursUTC(markets: MarketCatalogue[],Hours:number): MarketCatalogue[] {
  const nowUtc = new Date(); // JS Date is already in UTC if you don't convert to local time
  const next24hUtc = addHours(nowUtc ,Hours);

  return markets.filter((m) => {
    if (!m.marketStartTime) return false;

    const marketTime = parseISO(m.marketStartTime); // assumed to be ISO UTC string like '2025-08-03T18:00:00Z'
    return isAfter(marketTime, nowUtc) && isBefore(marketTime, next24hUtc);
  });
}