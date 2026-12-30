# How much space does repeated conversation history take?

We stored each distinct message once per run and kept a list of message IDs for each input. With ZSTD, this used **155 MB** for the text and the data needed to rebuild it. Keeping every complete input in run order used **852 MB** in Stage 1. Sharing messages across all runs saved another 13 MB.

We rebuilt every recorded input and checked it against the original. We still need to measure how long it takes to open an individual run. The prototype reads all the distinct pieces into memory.

## What repeats?

Imagine three recorded inputs. The first contains messages A and B. The next contains A, B and C. The third contains A, B and D. Each complete input is different. All three start with A and B. We can store A and B once and keep three short lists that refer to them.

We read all 626,278 Exgentic steps. Of these, 335,077 contained input text. All 335,077 parsed as lists. They contained 12,857,390 message occurrences and 20,898,018,014 bytes before compression.

| What we counted | Bytes seen earlier in the same run | Bytes seen only in another run |
|---|---:|---:|
| Entire input matches | 30.71% | 1.04% |
| Same conversation start through a complete message | 95.26% | 0.49% |
| Same message piece anywhere | 95.31% | 0.53% |

Read each row separately. The counts overlap. We keep spaces, punctuation and the closing bracket so we can recover the exact bytes. A message in the first position can have different punctuation from the same message later in the list.

Large runs contribute more bytes. If we give each of the 10,063 traces with input text equal weight, the median share of repeated starts within a run was **86.63%**. In 2,219 traces, at least one complete input appeared more than once. See the [full counts](full.json).

These are recorded inputs, including simulator and judge calls. The publisher can reconstruct inputs, and our import doesn't preserve the flags needed to distinguish those cases. A repeated conversation start tells us nothing on its own about provider billing, cache hits or whether an agent repeated an action unnecessarily.

## Did it still help after compression?

| How we stored the input | LZ4 | ZSTD level 3 |
|---|---:|---:|
| Complete inputs in run order | 5,156.1 MB | 852.1 MB |
| One copy of each piece per run | 275.3 MB | 155.0 MB |
| One copy of each piece across all runs | 245.5 MB | 141.8 MB |

We used decimal MB. The first row comes from the [full Stage 1 test](../full/codecs-all.tsv). The [new measurements](full-sizes.tsv) include compressed text, piece IDs, row IDs, presence flags and the ordered lists of IDs. With ZSTD, the per-run design used 153.2 MB for text and 1.8 MB for everything else we counted.

These are compressed column sizes. They exclude table indexes, other trace fields and the memory needed to find duplicates. The prototype also changes how ClickHouse groups small pieces for compression and how it encodes IDs. The 82% reduction compares the two designs as tested. We haven't isolated the effect of each change.

As a cross-check, we also [counted repeats](sample.json) and [tested all three designs together](sizes.tsv) on the same smaller sample used in Stage 1. Complete inputs took 69.24 MB with ZSTD, close to the [previous 69.46 MB](../full/codecs.tsv). The per-run design took 9.89 MB.

## How we checked it

We saved a SHA-256 checksum of each original input. For each of the two new designs and both compression methods, we read the data back from ClickHouse, joined the pieces in order and compared every checksum. All 335,077 inputs matched in all four tests. We also checked row order, missing inputs and the total row count.

[Repeat the experiment](../../study/context/README.md). To decide whether this is worth using, compare single-run retrieval time, memory use and the cost of new writes against the complete-input table. Start with the per-run design. It captures most of the space saving without requiring different runs to share stored text.
