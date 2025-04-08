import { format } from 'date-fns';

export function formatToCustomDateString(date: Date): string {
  return format(date, 'MM/dd/yyyy, hh:mm:ss a');
}

export function getSanitizedRedisUrl(redisUrl: string): string {
  return redisUrl.endsWith('/') ? redisUrl.slice(0, -1) : redisUrl;
}

export  function chunkArray<T>(array: T[], size: number): T[][] {
  return Array.from({ length: Math.ceil(array.length / size) }, (_, i) =>
      array.slice(i * size, i * size + size)
  );
}

export  function extractBfStreamStatusValues(snapshot: Record<string, any>): any[] {
  return Object.entries(snapshot)
    .filter(([key]) => key.startsWith("bf_"))
    .map(([, value]) => value);
}

