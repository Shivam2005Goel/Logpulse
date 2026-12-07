# Evaluation (detection part, phase 5; rest in phase 12)

`python -m logpulse.eval --dataset <ds>` → `artifacts/<ds>/eval.json` (also run at the end of the pipeline when labels exist).
- **Session detection** (HDFS per block, OpenStack per instance): precision, recall, F1, false-alarm rate = FP / (FP + TN), on the **held-out test split only**; counts TP/FP/FN/TN.
- **Parsing:** Loghub grouping accuracy on `*_2k` samples (exact-group match per line).
- **System:** ms per pipeline stage (`run_summary.json`).
- No labels → no P/R/F1; the UI says so instead of showing a number.
