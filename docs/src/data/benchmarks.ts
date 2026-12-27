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

export const clusterServers = ['objelith', 'Silo', 'RustFS', 'Garage'] as const;

export const clusterGet64k: Row = { test: 'GET 64 KiB, objects/s', values: [16093, 2485, 1737, 2836] };

export const cluster: Row[] = [
  { test: 'GET 4 KiB, objects/s', values: [32209, 3277, 1821, 5345] },
  clusterGet64k,
  { test: 'GET 129 KiB, objects/s', values: [7669, 2226, 1519, 2126] },
  { test: 'GET 1 MiB, MiB/s', values: [990, 876, 425, 651] },
  { test: 'GET 8 MiB, MiB/s', values: [900, 954, 574, 643] },
  { test: 'GET 4 KiB out of 8 MiB, requests/s', values: [2234, 1643, 469, 735] },
  { test: 'PUT 4 KiB, objects/s', values: [2321, 491, 466, 618] },
  { test: 'PUT 64 KiB, objects/s', values: [843, 391, 375, 526] },
  { test: 'PUT 129 KiB, objects/s', values: [896, 346, 292, 428] },
  { test: 'PUT 1 MiB, MiB/s', values: [265, 156, 112, 126] },
  { test: 'PUT 8 MiB, MiB/s', values: [384, 286, 186, 148] },
  { test: 'HEAD, requests/s', values: [36332, 4713, 1769, 11366] },
  { test: 'List all 2,000 objects, times/s', values: [1332, 16, 44, 39] },
  { test: 'DELETE, objects/s', values: [2355, 1601, 254, 1046] },
  { test: 'Mixed, operations/s', values: [2771, 854, 850, 1519] },
  { test: 'Mixed p99, ms', values: [113, 166, 138, 62], lowerIsBetter: true },
  { test: 'PUT 64 KiB p99, ms', values: [264, 172, 184, 167], lowerIsBetter: true },
  { test: 'PUT p99 at 50 req/s, ms', values: [17.8, 22.8, 30.7, 126.9], lowerIsBetter: true, decimals: 1 },
  { test: 'GET p99 at 50 req/s, ms', values: [50.3, 9.9, 10.4, 50.7], lowerIsBetter: true, decimals: 1 },
  { test: 'Idle memory per node, MiB', values: [10, 151, 190, 29], lowerIsBetter: true },
  { test: 'Disk used per byte stored, 64 KiB objects', values: [5.8, 2.3, 2.3, 3.3], lowerIsBetter: true, decimals: 1 },
  { test: 'Disk used per byte stored, 8 MiB objects', values: [2, 2, 2, 3], lowerIsBetter: true, decimals: 1 },
];

export const clusterNodeDown: Row[] = [
  { test: 'GET 64 KiB, objects/s', values: [11463, 2077, 1175, 1782] },
  { test: 'PUT 64 KiB, objects/s', values: [546, 383, 163, 443] },
  { test: 'GET 1 MiB, MiB/s', values: [683, 688, 310, 376] },
  { test: 'PUT 1 MiB, MiB/s', values: [195, 165, 67, 70] },
];
