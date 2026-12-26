"""
LSTM training script using VictoriaMetrics data.
Train LSTM models on request rate for Kubernetes workloads.
"""

import os
import sys
import pandas as pd
import numpy as np
import json
from datetime import datetime
import logging
from pathlib import Path
import joblib

# Add the project root to the path
sys.path.append(str(Path(__file__).parent.parent))

from models.lstm_model import LSTMForecastModel, purged_split_indices
from data.metrics_store import shown_url
from data.victoriametrics_collector import VictoriaMetricsCollector
from data import gapfill

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)



# The model needs sequence_length input steps plus STEPS_AHEAD target steps per training sequence,
# and both the outer 80/20 (train/test) split here and the inner 80/20 (train/validation) split in
# LSTMForecastModel.train must leave at least one sequence. Validity is decided by counting the
# sequences that would actually be built, not by a fractional threshold (see sequence_budget()).
EXPECTED_CADENCE_S = 600
CADENCE_TOLERANCE_S = 30      # a grid sample may deviate this much from its 10-minute slot
DEFAULT_SEQUENCE_LENGTH = 144  # 24 h of ten-minute steps (LSTMForecastModel default)
STEPS_AHEAD = 6                # one hour of ten-minute steps (LSTMForecastModel.STEPS_AHEAD)

# D-1068 (2026-09-30): the hybrid's BiLSTM is trained with a bounded activation. With the shipped 'relu' (unbounded,
# no gradient clipping) 7 of 26 live trainings ended with non-finite loss and 4 more collapsed; in the declared
# experiment on three live windows x four seeds, 'relu' diverged once, clipnorm 1.0 did not prevent it, and 'tanh'
# had zero failures and the lowest mean network MAE (claude-cycle-20260927/stabilization-live-20260930/).
# TRAIN_ACTIVATION overrides it for experiments; the model class keeps its own default for other callers.
TRAIN_ACTIVATIONS = ("tanh", "relu")


def training_activation() -> str:
    value = os.environ.get("TRAIN_ACTIVATION", "tanh").strip()
    if value not in TRAIN_ACTIVATIONS:
        raise ValueError(f"TRAIN_ACTIVATION must be one of {TRAIN_ACTIVATIONS}, got {value!r}")
    return value


def sequence_budget(n_points: int, sequence_length: int = DEFAULT_SEQUENCE_LENGTH,
                    steps_ahead: int = STEPS_AHEAD, imputed=None) -> dict:
    """How many sequences a contiguous run of n_points ten-minute observations yields.

    The outer split is train_rows = int(0.8 * n) (train_lstm_for_metric). The inner split is
    NOT recomputed here: it calls models.lstm_model.purged_split_indices, the same function
    LSTMForecastModel.train uses, so eligibility is decided and enforced by one rule
    (Codex C-57). The previous version counted an 80/20 split of the sequence LIST, which the
    purged split replaced; it reported 189 points as trainable when the deployed split yields
    zero training sequences there and raises. Evaluation needs the remaining test rows to hold
    at least one sequence as well; it is optional.
    """
    b = _budget(n_points, sequence_length, steps_ahead, imputed=imputed)
    b["min_points_for_training"] = min_points_for_training(sequence_length, steps_ahead)
    return b


def _budget(n_points, sequence_length, steps_ahead, imputed=None):
    window = sequence_length + steps_ahead
    train_rows = int(0.8 * n_points)
    test_rows = n_points - train_rows
    seqs = max(0, train_rows - window + 1)
    # The inner split comes from the model itself, not from a second implementation here.
    train_idx, val_idx = purged_split_indices(train_rows, sequence_length, steps_ahead,
                                              n_sequences=seqs, imputed=imputed)
    return {"points": n_points, "train_rows": train_rows, "test_rows": test_rows, "window": window,
            "sequences": seqs, "train_sequences": int(len(train_idx)),
            "validation_sequences": int(len(val_idx)),
            "evaluation_available": test_rows >= window}


def min_points_for_training(sequence_length: int = DEFAULT_SEQUENCE_LENGTH, steps_ahead: int = STEPS_AHEAD) -> int:
    """Smallest n such that the budget has >= 1 training and >= 1 validation sequence."""
    n = sequence_length + steps_ahead
    while True:
        b = _budget(n, sequence_length, steps_ahead)
        if b["train_sequences"] >= 1 and b["validation_sequences"] >= 1:
            return n
        n += 1


def preflight_history(df, sequence_length: int = DEFAULT_SEQUENCE_LENGTH, steps_ahead: int = STEPS_AHEAD,
                      mask: dict = None, role: str = "benchmark", fill: bool = True):
    """Validate fetched history against an explicit ten-minute grid, apply the validity mask, fill
    bounded interior gaps under the predeclared rule, and decide by the sequences actually built.

    Returns (ok, reason, prepared_df, info). prepared_df carries columns timestamp, value, imputed;
    info records the mask application and every gap decision (copied into provenance).
    """
    import numpy as np
    import pandas as pd
    info = {"raw_points": 0 if df is None else int(len(df)), "pandas": pd.__version__}
    need = min_points_for_training(sequence_length, steps_ahead)
    if df is None or df.empty:
        return False, "insufficient history: have 0 of %d ten-minute points" % need, None, info
    d = df[["timestamp", "value"]].copy()
    d["value"] = pd.to_numeric(d["value"], errors="coerce")
    n_nonfinite = int((~np.isfinite(d["value"])).sum())
    d = d[np.isfinite(d["value"])]
    d["timestamp"] = pd.to_datetime(d["timestamp"], utc=True)
    d = d.sort_values("timestamp")
    n_dup = int(d["timestamp"].duplicated().sum())
    d = d.drop_duplicates("timestamp", keep="last")
    info.update({"nonfinite_dropped": n_nonfinite, "duplicates_dropped": n_dup})
    if d.empty:
        return False, "insufficient history: no finite observations", None, info
    epoch = ((d["timestamp"] - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta(seconds=1)).astype("int64")
    slot = ((epoch + EXPECTED_CADENCE_S // 2) // EXPECTED_CADENCE_S) * EXPECTED_CADENCE_S
    off = (epoch - slot).abs()
    n_offgrid = int((off > CADENCE_TOLERANCE_S).sum())
    keep = off <= CADENCE_TOLERANCE_S
    d = d[keep].copy(); d["slot"] = slot[keep]
    d = d.drop_duplicates("slot", keep="last")
    info["offgrid_dropped"] = n_offgrid
    if d.empty:
        return False, "unexpected cadence: no samples on the ten-minute grid", None, info
    # --- validity mask (raw data untouched; decisions recorded) ---
    points = list(zip(d["slot"].astype(int).tolist(), d["value"].astype(float).tolist()))
    points, mask_info = gapfill.apply_mask(points, mask or {"intervals": []}, role=role)
    info["mask"] = mask_info
    if not points:
        return False, "insufficient history: nothing left after the validity mask", None, info
    slots = np.array([t for t, _ in points])
    expected = int((slots[-1] - slots[0]) // EXPECTED_CADENCE_S) + 1
    breaks = int((np.diff(slots) != EXPECTED_CADENCE_S).sum())
    info.update({"grid_first": gapfill._iso(int(slots[0])), "grid_last": gapfill._iso(int(slots[-1])),
                 "expected_slots": expected, "present_slots": int(len(slots)), "missing_slots": int(expected - len(slots)),
                 "contiguous_runs": breaks + 1})
    # --- bounded interior-gap fill (predeclared rule), then select the longest contiguous run ---
    cutoff = int(slots[-1])
    if fill:
        # partition boundary: the outer 80/20 split of the run that WOULD be selected without filling
        raw_run = gapfill._longest_run(points, EXPECTED_CADENCE_S)
        boundaries = [raw_run[int(0.8 * len(raw_run))][0]] if len(raw_run) >= 5 else []
        run, flags, fill_rec = gapfill.fill_interior_gaps(points, cutoff=cutoff, boundaries=boundaries,
                                                          forbidden=gapfill.mask_intervals(mask))
    else:
        run = gapfill._longest_run(points, EXPECTED_CADENCE_S); flags = [False] * len(run)
        fill_rec = {"algorithm": None, "gaps_filled": 0, "slots_filled_in_window": 0, "window_points": len(run)}
    info["gap_fill"] = fill_rec
    info.update({"contiguous_run_points": len(run),
                 "run_first": gapfill._iso(run[0][0]) if run else None, "run_last": gapfill._iso(run[-1][0]) if run else None})
    # The gate must use the counts TRAINING will get, not the unfiltered ones (Codex C-60):
    # the model drops validation sequences whose target window touches a gap-filled slot and
    # then refuses an empty remainder, so gating on unfiltered counts can promise a run that
    # immediately raises. `flags` is the per-row imputed mask for `run`; the model sees only
    # the outer training rows, so that prefix of the mask is what decides.
    n = len(run); window = sequence_length + steps_ahead
    train_rows = int(0.8 * n)
    budget = sequence_budget(len(run), sequence_length, steps_ahead,
                             imputed=list(flags)[:train_rows] if flags else None)
    def _valid_targets(lo, hi):  # sequences fully inside rows [lo, hi) with genuine target labels
        cnt = 0
        for i in range(lo, hi - window + 1):
            if not any(flags[i + sequence_length:i + window]):
                cnt += 1
        return cnt
    budget["train_sequences_genuine_targets"] = _valid_targets(0, train_rows)
    budget["test_sequences_genuine_targets"] = _valid_targets(train_rows, n)
    info["sequence_budget"] = budget
    if budget["train_sequences"] < 1 or budget["validation_sequences"] < 1:
        why = "insufficient history: have %d of %d ten-minute points" % (n, need)
        if info["missing_slots"]:
            why += " in the longest contiguous run (%d slot(s) missing after mask and bounded fill)" % info["missing_slots"]
        return False, why, None, info
    prepared = pd.DataFrame({"timestamp": [pd.Timestamp(t, unit="s") for t, _ in run],
                             "value": [v for _, v in run], "imputed": flags})
    return True, "ok: %d contiguous points (%d train / %d validation sequences; %d imputed slots; evaluation %s)" % (
        n, budget["train_sequences"], budget["validation_sequences"], int(sum(flags)),
        "available" if budget["evaluation_available"] else "unavailable"), prepared, info


def train_lstm_for_metric(
    df: pd.DataFrame,
    app_name: str,
    metric_type: str,
    model_dir: Path,
    epochs: int = 50,
    min_data_points: int = None,
    atomic: bool = False,
    sequence_length: int = DEFAULT_SEQUENCE_LENGTH,
    artifact_key: str = None,
    previous_meta: dict = None,
) -> dict:
    """
    Train LSTM model for a specific metric.

    artifact_key (metric contract, B4c): publish as lstm_<artifact_key>.pkl (the namespace-aware registry key) instead
    of the legacy lstm_<app>_<metric>.pkl. previous_meta: the previous training's sidecar, already checked by the
    caller to belong to the same autoscaler, target, query and contract ({} = no usable previous evidence); None keeps
    the legacy behaviour of reading the legacy sidecar next to the model.

    Args:
        df: DataFrame with columns [timestamp, value]
        app_name: Application name
        metric_type: 'cpu', 'memory', or 'requests'
        model_dir: Directory to save trained model
        epochs: Number of training epochs
        min_data_points: Minimum data points (auto-adjusted based on metric type)
        atomic: If True, save to .tmp file and return tmp path (caller handles rename)

    Returns:
        Training results dictionary
    """
    logger.info(f"Training LSTM for {app_name} - {metric_type}")
    logger.info(f"Data points: {len(df)}")
    logger.info(f"Value range: {df['value'].min():.2f} - {df['value'].max():.2f}")

    # Auto-adjust minimum based on metric type
    if min_data_points is None:
        if metric_type == "requests":
            min_data_points = 60  # Lower threshold for sparse Istio metrics
        else:
            min_data_points = 120  # Standard threshold

    if len(df) < min_data_points:
        raise ValueError(f"Insufficient data: {len(df)} points (minimum {min_data_points} required)")

    # Prepare data (an optional 'imputed' column flags gap-filled slots; see data/gapfill.py)
    df = df.copy()
    df.set_index('timestamp', inplace=True)
    df = df.sort_index()
    imputed = df['imputed'].to_numpy() if 'imputed' in df.columns else None
    if imputed is not None:
        df = df.drop(columns=['imputed'])

    # Split data: 80% train, 20% test
    train_size = int(0.8 * len(df))
    train_data = df[:train_size]
    test_data = df[train_size:]

    logger.info(f"Train size: {len(train_data)}, Test size: {len(test_data)}")

    # Provenance boundaries (UTC): training data start/end (= training cutoff), outer split boundary
    data_start = df.index[0]; train_end = train_data.index[-1]
    test_start = test_data.index[0] if len(test_data) else None
    data_end = df.index[-1]

    # Initialize and train model (sequence_length is the model default unless a smoke test overrides it)
    model = LSTMForecastModel(sequence_length=sequence_length)

    try:
        train_imputed = imputed[:train_size] if imputed is not None else None
        test_imputed = imputed[train_size:] if imputed is not None else None
        activation = training_activation()
        logger.info(f"Network activation: {activation} (D-1068)")
        training_result = model.train(train_data, target_column='value', epochs=epochs, imputed=train_imputed,
                                      activation=activation)
        logger.info(f"Training completed successfully")

        # Evaluate on test data (sequences with an imputed target label are excluded from the metrics).
        # The whole series is attached as the previous-day lookup's history (the lookup reads only days
        # before each origin, so this is leak-free) so that evaluate() scores the SERVED blend, and the
        # pattern weight is then selected on that held-out partition (training/blend_selection.py).
        from training.blend_selection import attach_history, history_from_sidecar, select_blend_weight
        attach_history(model, df['value'])
        network_eval = model.evaluate(test_data, target_column='value', imputed=test_imputed)
        # The stable rule pools the previous trainings' held-out evidence and keeps an incumbent blend
        # (hysteresis); both come from the previous sidecar next to the model, which the caller overwrites
        # only after this function returns. A sidecar from another rule contributes nothing.
        if previous_meta is not None:
            previous, history_parts = history_from_sidecar(previous_meta)
            evidence_from = "the previous sidecar of the same signal" if previous_meta else "none (no matching sidecar)"
        else:
            prev_sidecar = Path(model_dir) / f"lstm_{app_name}_{metric_type}.meta.json"
            previous, history_parts = history_from_sidecar(prev_sidecar)
            evidence_from = prev_sidecar.name if prev_sidecar.exists() else "no sidecar"
        logger.info(f"Blend selection evidence: previous={previous}, pooled previous partitions={len(history_parts)} "
                    f"(from {evidence_from})")
        blend_selection = select_blend_weight(model, test_data, imputed=test_imputed,
                                              previous=previous, history_partitions=history_parts)
        eval_result = model.evaluate(test_data, target_column='value', imputed=test_imputed)
        if eval_result.get('rmse') is None:
            logger.info(f"Evaluation - {eval_result.get('evaluation', 'unavailable')}")
        else:
            logger.info(f"Evaluation ({eval_result.get('scored')}) - RMSE: {eval_result['rmse']:.4f}, "
                        f"MAE: {eval_result['mae']:.4f}; network only MAE: "
                        f"{(eval_result.get('network_only') or {}).get('mae')}")
        logger.info("BLEND_SELECTION " + json.dumps(blend_selection, default=str, sort_keys=True))

        # Make sample prediction -- Phase 16: Dense(6) outputs exactly 6 steps
        prediction = model.predict(steps_ahead=6, confidence_level=0.95)  # 1 hour ahead (6 * 10min)
        logger.info(f"Sample prediction confidence: {prediction['confidence']:.3f}")

        # Save model
        stem = f"lstm_{artifact_key}" if artifact_key else f"lstm_{app_name}_{metric_type}"
        model_path = model_dir / f"{stem}.pkl"
        if atomic:
            # A private candidate per attempt (overlapping trainings never share a temporary file).
            suffix = f".{os.getpid()}.{os.urandom(4).hex()}.tmp" if artifact_key else ".tmp"
            tmp_path = model_dir / f"{stem}.pkl{suffix}"
            joblib.dump(model, tmp_path)
            logger.info(f"Model saved to {tmp_path} (atomic mode, awaiting rename)")
        else:
            joblib.dump(model, model_path)
            logger.info(f"Model saved to {model_path}")

        result = {
            "success": True,
            "app_name": app_name,
            "metric_type": metric_type,
            "data_points": len(df),
            "train_points": len(train_data),
            "test_points": len(test_data),
            "training_metrics": training_result.get('training_metrics', {}),
            "evaluation_metrics": eval_result,
            "evaluation_before_selection": network_eval,
            "blend_selection": blend_selection,
            "sample_prediction_confidence": prediction['confidence'],
            "model_path": str(model_path),
            "trained_at": datetime.utcnow().isoformat() + "Z",
            "sequence_length": sequence_length,
            "steps_ahead": STEPS_AHEAD,
            "epochs_requested": epochs,
            "data_start": data_start.isoformat() + "Z",
            "training_cutoff": data_end.isoformat() + "Z",
            "train_end": train_end.isoformat() + "Z",
            "test_start": (test_start.isoformat() + "Z") if test_start is not None else None,
            "model_metadata": training_result.get('metadata', {}),
            "imputed_slots_total": int(imputed.sum()) if imputed is not None else 0,
            "imputed_slots_train": int(imputed[:train_size].sum()) if imputed is not None else 0,
            "imputed_slots_test": int(imputed[train_size:].sum()) if imputed is not None else 0
        }

        if atomic:
            result["tmp_model_path"] = str(tmp_path)

        return result

    except Exception as e:
        logger.error(f"Training failed: {e}", exc_info=True)
        return {
            "success": False,
            "error": str(e),
            "app_name": app_name,
            "metric_type": metric_type
        }


def train_requests_only(
    vm_url: str,
    namespace: str,
    workload_name: str,
    app_name: str,
    baseline_rpm: float = 60000,
    hours: int = 168,
    model_dir: Path = None,
    epochs: int = 50,
    sequence_length: int = DEFAULT_SEQUENCE_LENGTH,
    mask: dict = None,
    role: str = "benchmark",
    fill: bool = True,
    query: str = None,
    artifact_key: str = None,
    previous_meta: dict = None,
) -> dict:
    """
    Train LSTM model for requests metric only.

    Used by CronJob training script. Fetches Istio request rate
    from VictoriaMetrics and trains a single requests model.

    Args:
        vm_url: VictoriaMetrics URL
        namespace: Kubernetes namespace
        workload_name: Workload name for Istio metrics
        app_name: Application name for model naming
        baseline_rpm: Baseline requests per minute for normalization
        hours: Hours of historical data to fetch
        model_dir: Directory to save models
        epochs: Training epochs

    Returns:
        Training result dictionary with tmp_model_path for atomic rename
    """
    logger.info(f"=== Training requests-only LSTM model for {app_name} ===")
    logger.info(f"VictoriaMetrics: {shown_url(vm_url)}")
    logger.info(f"Target: {namespace}/{workload_name}")
    logger.info(f"Fetching {hours} hours of data")

    if query is not None:
        # Metric contract (B4c): the autoscaler's compiled query through the strict, bounded history reader (one
        # valid series, req/s converted to req/min once, on the 10-minute grid). A refused or unavailable history
        # is a failed training, never a repaired one.
        from data.history import HistoryRefused, HistoryUnavailable, query_history
        try:
            points = query_history(vm_url, query, hours=hours)
        except (HistoryRefused, HistoryUnavailable) as e:
            logger.error(f"History for {namespace}/{workload_name} not usable: {e}")
            return {"success": False, "error": f"history not usable: {e}"}
        df = pd.DataFrame({"timestamp": pd.to_datetime([pt["timestamp"] for pt in points]),
                           "value": [pt["value"] for pt in points]}) if points else None
    else:
        # Legacy path (no autoscaler reference): the built-in Istio query.
        collector = VictoriaMetricsCollector(vm_url)
        df = collector.get_istio_request_rate(
            destination_workload=workload_name,
            namespace=namespace,
            hours=hours
        )

    if df is None or df.empty:
        logger.error("No request rate metrics retrieved from VictoriaMetrics")
        return {"success": False, "error": "No request rate metrics available"}

    logger.info(f"Fetched {len(df)} data points for requests metric")

    # Explicit ten-minute-grid preflight: decides by the sequences that will actually be built.
    ok, reason, prepared, info = preflight_history(df, sequence_length=sequence_length, mask=mask, role=role, fill=fill)
    logger.info("Preflight: %s", json.dumps(info, default=str))
    if not ok:
        logger.warning("Training skipped - %s", reason)
        return {"success": False, "skipped": True, "error": reason, "preflight": info}
    logger.info("Preflight %s", reason)
    df = prepared

    # Prepare model directory
    if model_dir is None:
        model_dir = Path(__file__).parent / "models"
    model_dir.mkdir(parents=True, exist_ok=True)

    # Train requests model with atomic write
    result = train_lstm_for_metric(
        df=df,
        app_name=app_name,
        metric_type="requests",
        model_dir=model_dir,
        epochs=epochs,
        atomic=True,
        sequence_length=sequence_length,
        artifact_key=artifact_key,
        previous_meta=previous_meta,
    )
    if isinstance(result, dict):
        result["preflight"] = info

    return result


# Legacy -- use train_requests_only() for CronJob
def train_from_victoriametrics(
    vm_url: str,
    namespace: str,
    pod_pattern: str,
    container: str,
    app_name: str,
    cpu_request_millicores: float = 50,
    memory_request_mb: float = 64,
    workload_name: str = None,
    baseline_rpm: float = 10000,
    use_request_metrics: bool = False,
    hours: int = 168,  # 7 days
    model_dir: Path = None,
    epochs: int = 50
) -> dict:
    """
    Fetch data from VictoriaMetrics and train LSTM models.

    Legacy function kept for manual use and /train endpoint compatibility.
    For CronJob training, use train_requests_only() instead.

    Args:
        vm_url: VictoriaMetrics URL
        namespace: Kubernetes namespace
        pod_pattern: Pod name pattern
        container: Container name
        app_name: Application name for model naming
        cpu_request_millicores: CPU request in millicores
        memory_request_mb: Memory request in MB
        workload_name: Workload name for Istio metrics (optional)
        baseline_rpm: Baseline requests per minute for normalization
        use_request_metrics: Whether to train on Istio request rate
        hours: Hours of historical data to fetch
        model_dir: Directory to save models
        epochs: Training epochs

    Returns:
        Dictionary with training results
    """
    logger.info(f"=== Training LSTM models for {app_name} ===")
    logger.info(f"VictoriaMetrics: {shown_url(vm_url)}")
    logger.info(f"Target: {namespace}/{pod_pattern}/{container}")
    logger.info(f"Fetching {hours} hours of data")
    if use_request_metrics:
        logger.info(f"Including Istio request rate (baseline: {baseline_rpm} rpm)")

    # Initialize collector
    collector = VictoriaMetricsCollector(vm_url)

    # Fetch metrics (CPU, memory, and optionally requests)
    if use_request_metrics:
        metrics = collector.get_application_metrics_with_requests(
            namespace=namespace,
            pod_pattern=pod_pattern,
            container=container,
            workload_name=workload_name,
            cpu_request_millicores=cpu_request_millicores,
            memory_request_mb=memory_request_mb,
            baseline_rpm=baseline_rpm,
            hours=hours,
            include_requests=True
        )
    else:
        metrics = collector.get_application_metrics(
            namespace=namespace,
            pod_pattern=pod_pattern,
            container=container,
            cpu_request_millicores=cpu_request_millicores,
            memory_request_mb=memory_request_mb,
            hours=hours
        )

    if not metrics:
        logger.error("No metrics retrieved from VictoriaMetrics")
        return {"success": False, "error": "No metrics available"}
    for key in list(metrics):
        ok, reason, prepared, _info = preflight_history(metrics[key])
        if not ok:
            logger.warning("Skipping %s model - %s", key, reason)
            metrics.pop(key)
        else:
            metrics[key] = prepared
    if not metrics:
        return {"success": False, "skipped": True, "error": "no metric passed the history preflight"}

    # Prepare model directory
    if model_dir is None:
        model_dir = Path(__file__).parent / "models"
    model_dir.mkdir(parents=True, exist_ok=True)

    results = {
        "app_name": app_name,
        "namespace": namespace,
        "pod_pattern": pod_pattern,
        "container": container,
        "models": {}
    }

    # Train CPU model
    if "cpu" in metrics:
        logger.info("\n--- Training CPU model ---")
        cpu_result = train_lstm_for_metric(
            df=metrics["cpu"],
            app_name=app_name,
            metric_type="cpu",
            model_dir=model_dir,
            epochs=epochs
        )
        results["models"]["cpu"] = cpu_result

    # Train Memory model
    if "memory" in metrics:
        logger.info("\n--- Training Memory model ---")
        memory_result = train_lstm_for_metric(
            df=metrics["memory"],
            app_name=app_name,
            metric_type="memory",
            model_dir=model_dir,
            epochs=epochs
        )
        results["models"]["memory"] = memory_result

    # Train Request Rate model (if available)
    if "requests" in metrics:
        logger.info("\n--- Training Request Rate model ---")
        request_result = train_lstm_for_metric(
            df=metrics["requests"],
            app_name=app_name,
            metric_type="requests",
            model_dir=model_dir,
            epochs=epochs
        )
        results["models"]["requests"] = request_result

    return results


def main():
    """Main training function."""

    # Import configuration
    sys.path.append(str(Path(__file__).parent.parent))
    from config import VICTORIA_METRICS_CONFIG, APPLICATIONS, TRAINING_CONFIG

    # Build configuration
    CONFIG = {
        "victoria_metrics_url": VICTORIA_METRICS_CONFIG["url"],
        "applications": APPLICATIONS,
        "hours": TRAINING_CONFIG["training_hours"],
        "epochs": TRAINING_CONFIG["epochs"],
        "model_dir": Path(TRAINING_CONFIG["model_dir"])
    }

    shown = {**CONFIG, "victoria_metrics_url": shown_url(CONFIG["victoria_metrics_url"])}
    logger.info("=== LSTM Training Pipeline ===")
    logger.info(f"Configuration: {json.dumps(shown, indent=2, default=str)}")

    all_results = []

    for app_config in CONFIG["applications"]:
        try:
            result = train_requests_only(
                vm_url=CONFIG["victoria_metrics_url"],
                namespace=app_config["namespace"],
                workload_name=app_config.get("workload_name", app_config["name"]),
                app_name=app_config["name"],
                hours=CONFIG["hours"],
                model_dir=CONFIG["model_dir"],
                epochs=CONFIG["epochs"]
            )
            all_results.append(result)

        except Exception as e:
            logger.error(f"Failed to train models for {app_config['name']}: {e}", exc_info=True)
            all_results.append({
                "app_name": app_config["name"],
                "success": False,
                "error": str(e)
            })

    # Save summary
    summary_path = CONFIG["model_dir"] / "training_summary.json"
    with open(summary_path, 'w') as f:
        json.dump({
            "training_date": datetime.utcnow().isoformat(),
            "config": shown,
            "results": all_results
        }, f, indent=2, default=str)

    logger.info(f"\n=== Training Complete ===")
    logger.info(f"Summary saved to: {summary_path}")

    # Print summary
    for result in all_results:
        app_name = result.get("app_name", "unknown")
        if result.get("success"):
            logger.info(f"  {app_name}: Successfully trained")
            if result.get("evaluation_metrics"):
                if result['evaluation_metrics'].get('rmse') is not None:
                    logger.info(f"    RMSE={result['evaluation_metrics']['rmse']:.4f}")
        else:
            logger.error(f"  {app_name}: Failed - {result.get('error')}")


if __name__ == "__main__":
    main()
