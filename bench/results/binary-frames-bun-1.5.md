# Binary JSON frame decoding on Bun 1.5

The default Sync serializer can reuse a UTF-8 decoder for complete WebSocket messages. A fresh decode resets the decoder state. The regression tests cover a truncated character followed by a valid message, byte order marks and slices of shared storage.

Run `bun bench/binaryFrames.ts` three times on the same host. Each invocation warms both methods once, alternates order and measures nine batches per method and size. The [samples](binary-frames-bun-1.5.jsonl) give nanoseconds per frame in baseline and reuse order. The table pools 27 samples per method and reports medians rounded to the nearest nanosecond.

| Payload | Input | New decoder each frame | Reused decoder |
|---|---|---:|---:|
| 128 B | Uint8Array | 269 | 244 |
| 128 B | ArrayBuffer | 302 | 245 |
| 1 KiB | Uint8Array | 1,108 | 1,126 |
| 1 KiB | ArrayBuffer | 1,106 | 1,055 |
| 16 KiB | Uint8Array | 12,921 | 12,624 |
| 16 KiB | ArrayBuffer | 12,585 | 12,837 |

On January 1, 2027, using patched Bun 1.5.0+absolute.1 on WSL Linux x64 pinned to CPU 5, 128-byte frames took 9–19% less decode time. Larger frames varied in both directions. This measures UTF-8 decoding and JSON parsing on synthetic Unicode messages. It excludes network I/O, string messages, authorization and delivery to subscribers. A separate build ran on other cores. No application throughput claim follows from this experiment.
