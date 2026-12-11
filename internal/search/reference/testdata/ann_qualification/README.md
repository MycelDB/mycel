# ANN qualification ground truth

These files contain exact Top-100 population indexes for the versioned datasets
in `../ann_qualification_contract_v1.json`. They contain no vector or query
values.

Verify every dataset and committed ground-truth file:

```sh
VERIFY_ANN_QUALIFICATION_GROUND_TRUTH=1 GOWORK=off \
  go test ./internal/search/reference \
  -run '^TestGenerateOrVerifyANNQualificationGroundTruth$' \
  -count=1 -v -timeout=30m
```

Regenerate one reviewed dataset intentionally:

```sh
ANN_QUALIFICATION_DATASET=ann-stress-random-ip-100k-768-v1 \
UPDATE_ANN_QUALIFICATION_GROUND_TRUTH=1 GOWORK=off \
  go test ./internal/search/reference \
  -run '^TestGenerateOrVerifyANNQualificationGroundTruth$' \
  -count=1 -v -timeout=30m
```

The regeneration output reports the dataset, ground-truth file and exact Top-K
digests. Update the contract only after reviewing those values. Ordinary tests
validate contract identity, file hashes, record bounds and the bounded Top-K
helper against exhaustive sorting.

Run one controlled 100,000-vector tuning dataset with a clean source tree:

```sh
MYCEL_ANN_TUNING_BENCHMARK=1 \
MYCEL_ANN_TUNING_DATASET=ann-stress-random-ip-100k-768-v1 \
GOWORK=off go test ./internal/index/hnsw \
  -run '^TestControlledANNTuningEvidence$' \
  -count=1 -v -timeout=45m
```

Mycel Lab scenario `SR-ANN-TUNING-001` runs all three tuning datasets with
clean-source provenance, bounded output and redaction.
