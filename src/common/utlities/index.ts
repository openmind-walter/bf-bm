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


export function filterMarketsWithinHoursUTC(
  markets: MarketCatalogue[],
  hours: number
): MarketCatalogue[] {
  const nowUtc = new Date();
  const nextUtc = addHours(nowUtc, hours);
  return markets.filter((m) => {
    if (!m.marketStartTime) return false;
    const marketTime = parseISO(m.marketStartTime);
    return isBefore(marketTime, nextUtc);
  });
}