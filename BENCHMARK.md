# Benchmark artifact

Everything outside this file and `conformance.json` is the model's output exactly as it was
produced, including any leftover scratch files. Nothing was fixed up before publishing.

| | |
| --- | --- |
| Suite | [Crash-safe MVCC key-value store](https://gist.github.com/zortos293/8c722f5ea3d51c0f0a2dbce68a5445ee) (`ledger-mvcc-wal`) |
| Model | GPT-5.5 (OpenAI) |
| Harness | Codex CLI codex-cli 0.145.0 |
| Settings | high reasoning, fast/priority tier |
| Access plan | Codex 20x plan |
| Conformance | 45/45 checks passed |
| Duration | 321s |
| Tokens | 50,619 input / 22,496 output / 1,097,472 cache read |
| Estimated cost | $3.692 |
| Run date | 2026-07-25 |

The task prompt is a single-shot instruction; the model was given no follow-up turns and no
human help. Grading is published at [outputbench.dev](https://outputbench.dev/suites/ledger-mvcc-wal).

`conformance.json` is the report from `tools/conformance/ledger-mvcc-wal/verify.py`, which drives the
submission as a subprocess over its JSONL protocol. It covers behavior only: `fsync`
placement, real concurrency, structure, and the quality of the model's own tests are judged
by reading the code.
