# Reproduction

Use the isolated [R1 build and capacity setup](../VYT-E2E-QFAE-13-R1/reproduce.md) and [V13 disposable database setup](../VYT-E2E-QFAE-13/run.md). Require the reviewed MBDC JAR, compiled tests and Surefire metadata in its sibling. Work in QFAE only. Use Java 21, offline Maven dependencies, PostgreSQL 17 on loopback 57281, TimescaleDB PostgreSQL 16 on loopback 57282 and the in-process disposable Kafka test kit. Run only against the named synthetic test databases with temporary test credentials. No broker login or actual feed. Use Python 3.12, assertions enabled, jsonschema with format support, referencing, mpmath, NumPy, pandas, SciPy, statsmodels and QuantLib as in [Q12](../VYT-E2E-QFAE-12/run.md). A fresh local directory is required for each episode.

1. Run the R1 build block through `mvn -o -B @settings clean verify` with its full flags for Postgres, shadow, Kafka, benchmarks and codecs. Use this revision's regression.py and identity.py below. Do not run the older identity check on changed inputs. For the before state use 27fad49ab31b5864834e5dceb304dc84546d4308 in a separate checkout and the R1 identity script there. From that checkout call the **absolute** V15 packaged.py in this tree with a fresh destination and `--before`. This uses the original Java package and omits the new delivery code.
2. On the candidate execute the following from QFAE. Point the kit variables at the separately retained original files and the extracted, unmodified price probe. The script uses the V13 bootstrap through the actual SQL export, compiles derived fixtures in scratch, then checks the independent consumer. There is no need to retain local grants or raw captures in Git.

```powershell
$c = 'docs/verification/VYT-E2E-QFAE-15/checks'
$r = 'docs/verification/VYT-E2E-QFAE-13-R1/checks'
$w = Join-Path (Get-Location) 'build/review-15'
New-Item -ItemType Directory -Path $w -ErrorAction Stop
python -B "$c/matrix.py"
python -B "$c/regression.py"
python -B "$c/mutations.py" before
python -B "$c/mutations.py" after
python -B "$c/packaged.py" "$w/combined"
python -B "$c/identity.py" "$w/combined/candidate"
python -B "$r/rehearse.py" "$w/cold"
python -B "$r/numerics.py" "$w/cold" $original10Scratch $original12Scratch
python -B "$c/prelive.py" $kitZip $catalogHtml
python -B "$kitFiles/check_prices.py" target/classes
```

The older numerics workflow requires original evaluation controls, including the earlier baseline directory and before.log. Keep those frozen. See the [queue test](../VYT-E2E-QFAE-13/run.md#queued-controls). Preserve a fixed JAR and test classpath while running other builds. The first and second full regressions covered 428 and 429 cases respectively. The extra test and changed projection gate enforce joint SSVI identification. The comparison across extracted application classes found changes between these packages only in AnalyticalValues and V30. All numerical, attestation and pricing code used in the earlier model/queue controls is byte-identical in the final package. The full v2 workflow was repeated on the final artifact.

## Capacity and corrections

Retain the R1 generator, day alignment and R2 extensions. Set $fixture and $more to those disposable directories. The original trial and old comparisons use R1 capacity.py with the original observer, current instrumented cohorts use V15 capacity.py. Use $w as parent of both a case directory and its UTF-8 .log. Capture stdout bytes without PowerShell table formatting.

```powershell
$url = 'jdbc:postgresql://127.0.0.1:57282/qfae_chain_test'
$cp = "$w/combined/candidate/args"
$env:PROFILE = 'compressed'
$env:WITNESS_INSTANCES = '1'
$env:CADENCE = '20'
$env:SLOTS = '48'
python -B "$c/capacity.py" "$w/sustained" $fixture $cp $more $url auto96
python -B "$r/audit_marks.py" "$w/sustained" $fixture 96 20 48
python -B "$c/roster.py" $fixture "$w/aligned" 5
$env:ROSTER = "$w/aligned"
$env:CONCENTRATE = '12'
$env:CADENCE = '5'
$env:SLOTS = '8'
python -B "$c/capacity.py" "$w/chain240" "$w/aligned" $cp $more $url auto240
python -B "$c/marks48.py" "$w/chain240" "$w/aligned" 240 5 8
```

Run chain96 without CONCENTRATE using 96, 10, 5. Negative controls use `--unaligned` for expanded or `--unaligned-future` for priced. Clear ROSTER and CONCENTRATE for ordinary controls. Set HOT=1 only for the 23-slot ATM test. For auditFinal and repeatFinal follow R1 explicit restart with EXPLICIT_AUDIT=1. Keep one physical stream worker plus replacement. The first trial overlapped queue and other tests. Use the counts and known observation tails in [episodes](episodes.tsv). Keep inherited harness exceptions in each episode log. Save the independent stdout to marks followed by the episode name and .log, except hot15 which uses hotPost.log after capture closed. The original observer can exit before later outputs become visible. Retain those discrepancies.

```powershell
python -B "$c/report.py" $w $fixture
python -B "$r/ledger.py" $w "$w/episodes.tsv" $fixture
python -B "$c/marks_table.py" $w "$w/episodes.tsv"
python -B "$c/latency.py" $w "$w/episodes.tsv" "$w/combined/received"
```

Save report.py stdout as UTF-8 episodes.tsv before running the remaining commands. Fields describing a population with zero qualified marks are intentionally absent from marks.tsv. Run each step separately, recording original exit status. Never use an optimized Python interpreter or suppress failed trial evidence.

## Independent campaign handoff

The ZIP SHA-256 is a836fe44fcdff67848f9c18195b320366d1c98625f682d83611da0044592e522. Catalog HTML SHA-256 is 9e945de93b57fd2b1184597339430f03bffff4f1f17a6729381d906c84bd5f46. The original cases.csv SHA-256 is 74a5a80c057ee23e4dc55568dc2b382e843a533ecf41a756fadf7f2ef9f8daf0. prelive.py verifies 814 distinct IDs and identical catalog bytes. It emits [22 additive cases](delta.csv) in the original column order. Keep the two namespaces separate.

Use the full Q2-PRICE reference population. Targeted equivalents included Q2-SET-02/03/07, FIELD book/price/quantity, AUTH field/account/generation, ROUTE spot/forward and model controls, LOAD-03/05/07–10, REC-06–10, EDGE-01–10 and decision replay. See the precise limitations in the recovery and field ledgers. These are development controls only. No original case disposition has been changed. The independent team must establish its own environment manifest, keep high-rate and outage failures visible and exercise the full catalog separately.
