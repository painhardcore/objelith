export const servers = ['objelith', 'MinIO', 'Silo', 'RustFS', 'Garage'] as const;

export type Row = { test: string; values: number[]; lowerIsBetter?: boolean; decimals?: number };

export const x86: Row[] = [
  { test: 'GET 64 KiB, objects/s', values: [6336, 1399, 1685, 2431, 780] },
  { test: 'PUT 64 KiB, objects/s', values: [1352, 419, 458, 428, 269] },
  { test: 'GET 8 MiB, MiB/s', values: [842, 570, 580, 353, 188] },
  { test: 'PUT 8 MiB, MiB/s', values: [250, 215, 208, 139, 54] },
  { test: 'Mixed, operations/s', values: [6316, 1606, 1856, 2472, 1772] },
  { test: 'GET p99 at 50 req/s, ms', values: [8.0, 9.0, 10.8, 15.4, 19.2], lowerIsBetter: true, decimals: 1 },
  { test: 'Initial fill, MiB/s', values: [119, 100, 94, 58, 44] },
  { test: 'Idle memory, MiB', values: [116, 476, 499, 212, 9], lowerIsBetter: true },
];

export const arm64: Row[] = [
  { test: 'GET 64 KiB, objects/s', values: [4402, 1451, 1723, 2020, 789] },
  { test: 'PUT 64 KiB, objects/s', values: [903, 255, 257, 291, 278] },
  { test: 'GET 8 MiB, MiB/s', values: [1389, 740, 749, 362, 192] },
  { test: 'PUT 8 MiB, MiB/s', values: [142, 128, 126, 105, 44] },
  { test: 'Mixed, operations/s', values: [3980, 1562, 1751, 1784, 1285] },
  { test: 'GET p99 at 50 req/s, ms', values: [2.0, 4.1, 3.9, 3.8, 5.8], lowerIsBetter: true, decimals: 1 },
  { test: 'Initial fill, MiB/s', values: [47.4, 44.2, 43.3, 40.7, 34.0], decimals: 1 },
  { test: 'Idle memory, MiB', values: [128, 512, 472, 131, 8.4], lowerIsBetter: true, decimals: 1 },
];
