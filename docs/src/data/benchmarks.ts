export const servers = ['objelith', 'Silo (MinIO fork)', 'RustFS', 'Garage'] as const;

export type Row = { test: string; values: number[]; lowerIsBetter?: boolean; decimals?: number };

export const x86Warp: Row[] = [
  { test: 'GET 64 KiB, objects/s', values: [33704, 6122, 7904, 1643] },
  { test: 'PUT 64 KiB, objects/s', values: [3953, 1134, 1579, 900] },
  { test: 'GET 8 MiB, MiB/s', values: [3578, 3498, 3104, 540] },
  { test: 'PUT 8 MiB, MiB/s', values: [725, 388, 379, 155] },
  { test: 'Mixed, operations/s', values: [14632, 3480, 3529, 1724] },
  { test: 'GET p99 at 50 req/s, ms', values: [0.49, 0.95, 1.35, 1.69], lowerIsBetter: true, decimals: 2 },
  { test: 'Memory after the tests, MiB', values: [151, 321, 252, 15], lowerIsBetter: true },
];

export const x86Anvil: Row[] = [
  { test: 'GET 64 KiB, objects/s', values: [38054, 5965, 8111, 1674] },
  { test: 'PUT 64 KiB, objects/s', values: [4357, 1160, 1624, 1020] },
  { test: 'GET 8 MiB, MiB/s', values: [4798, 3725, 3327, 540] },
  { test: 'PUT 8 MiB, MiB/s', values: [715, 415, 390, 241] },
  { test: 'Mixed, operations/s', values: [16173, 3678, 3541, 1849] },
  { test: 'GET p99 at 50 req/s, ms', values: [1.67, 1.88, 1.97, 2.75], lowerIsBetter: true, decimals: 2 },
  { test: 'Memory after the tests, MiB', values: [157, 339, 410, 15], lowerIsBetter: true },
];

export const arm64Warp: Row[] = [
  { test: 'GET 64 KiB, objects/s', values: [48229, 7949, 8229, 2686] },
  { test: 'PUT 64 KiB, objects/s', values: [5206, 1831, 1805, 1065] },
  { test: 'GET 8 MiB, MiB/s', values: [6538, 3734, 3410, 800] },
  { test: 'PUT 8 MiB, MiB/s', values: [768, 465, 448, 198] },
  { test: 'Mixed, operations/s', values: [18648, 5014, 3736, 2456] },
  { test: 'GET p99 at 50 req/s, ms', values: [0.34, 0.65, 1.17, 0.93], lowerIsBetter: true, decimals: 2 },
  { test: 'Memory after the tests, MiB', values: [168, 322, 213, 15], lowerIsBetter: true },
];

export const arm64Anvil: Row[] = [
  { test: 'GET 64 KiB, objects/s', values: [48706, 7441, 8217, 2739] },
  { test: 'PUT 64 KiB, objects/s', values: [5550, 1886, 1822, 1192] },
  { test: 'GET 8 MiB, MiB/s', values: [6755, 3818, 3333, 801] },
  { test: 'PUT 8 MiB, MiB/s', values: [773, 493, 465, 252] },
  { test: 'Mixed, operations/s', values: [19776, 5161, 3610, 2587] },
  { test: 'GET p99 at 50 req/s, ms', values: [1.45, 1.56, 2.17, 1.89], lowerIsBetter: true, decimals: 2 },
  { test: 'Memory after the tests, MiB', values: [163, 327, 336, 17], lowerIsBetter: true },
];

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
