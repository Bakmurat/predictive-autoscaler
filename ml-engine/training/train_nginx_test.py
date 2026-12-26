#!/usr/bin/env python3
"""
Train LSTM model for nginx-test deployment from VictoriaMetrics.
Trains only the requests model with atomic writes and sanity checks.
"""

import os
import sys
import json
import time
from pathlib import Path
import logging
from datetime import datetime

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from training.train_lstm_from_vm import train_requests_only
from data.metrics_store import shown_url
from config import VICTORIA_METRICS_CONFIG
from api.identity import KubeReader, LookupFailed, ProvenanceRefused, resolve_autoscaler
from api.registry import artifact_paths, model_key

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def provenance_fields(signal, pa_ns: str, pa_name: str) -> dict:
    """The sidecar's identity and query provenance (api/registry.py REQUIRED_META), plus the query text."""
    return {"namespace": signal.namespace, "name": signal.name, "metric": signal.metric,
            "metric_query": signal.query, "metric_query_sha256": signal.sha256, "contract": signal.contract,
            "pa_uid": signal.autoscaler_uid, "target_uid": signal.target_uid,
            "autoscaler": {"namespace": pa_ns, "name": pa_name, "generation": signal.generation}}


LOCK_WAIT_S = float(os.environ.get("TRAINING_LOCK_WAIT_S", "1800"))


def acquire_publication_lock(model_dir: Path, key: str, wait_s: float = LOCK_WAIT_S):
    """Serialize trainings of one artifact key across processes (CronJob runs, a cold-start Job, a manual Job) from
    candidate creation to sidecar publication. Returns the open lock file; the lock lasts until it is closed or the
    process exits. Raises TimeoutError when another training holds it for longer than wait_s."""
    import fcntl
    fh = open(Path(model_dir) / f"lstm_{key}.lock", "a+")
    deadline = time.monotonic() + wait_s
    while True:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fh
        except BlockingIOError:
            if time.monotonic() >= deadline:
                fh.close()
                raise TimeoutError(f"another training of {key} has held the publication lock for over {wait_s:.0f} s")
            time.sleep(min(5.0, max(0.05, wait_s / 20)))


def _sha256_file(path: Path) -> str:
    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def publish_candidate(tmp_path: Path, final_path: Path) -> str:
    """Publish this attempt's validated candidate: its digest is taken from its own bytes BEFORE the rename (never from
    a final path another writer could replace), and the published file must still have that digest."""
    candidate_sha = _sha256_file(tmp_path)
    os.rename(str(tmp_path), str(final_path))
    published_sha = _sha256_file(final_path)
    if published_sha != candidate_sha:
        raise RuntimeError(f"{final_path.name} changed during publication (candidate {candidate_sha[:12]}, "
                           f"published {published_sha[:12]}): another writer bypassed the publication lock")
    return candidate_sha


def previous_evidence(meta_path: Path, signal) -> dict:
    """The previous sidecar if it belongs to exactly this signal, else {} (its blend evidence must not carry over)."""
    try:
        meta = json.loads(Path(meta_path).read_text())
    except (OSError, ValueError):
        return {}
    if not isinstance(meta, dict):
        return {}
    same = (meta.get("metric") == signal.metric
            and meta.get("metric_query_sha256") == signal.sha256 and meta.get("contract") == signal.contract
            and meta.get("pa_uid") == signal.autoscaler_uid and meta.get("target_uid") == signal.target_uid
            and meta.get("namespace") == signal.namespace and meta.get("name") == signal.name)
    if not same:
        logger.info(f"Previous sidecar {Path(meta_path).name} is from another signal: its blend evidence is not used")
        return {}
    return meta


def main():
    """Main training function for nginx-test (requests model only)."""
    start_time = time.time()

    logger.info("=" * 80)
    logger.info("Training LSTM Requests Model for Nginx Test Deployment")
    logger.info("=" * 80)

    # Configuration
    vm_url = os.environ.get("PROMETHEUS_URL") or VICTORIA_METRICS_CONFIG["url"]
    logger.info(f"Metrics endpoint: {shown_url(vm_url)}")

    # Metric contract (B4c): the model is trained for one PredictiveAutoscaler, on exactly its compiled query, and
    # carries that provenance; the forecasting service serves nothing else. TRAINING_TARGET=<namespace>/<autoscaler>.
    target = os.environ.get("TRAINING_TARGET", "")
    if target.count("/") != 1:
        logger.error("TRAINING_TARGET=<namespace>/<predictive-autoscaler> is required (models without the "
                     "autoscaler's query provenance are never served)")
        sys.exit(2)
    pa_ns, pa_name = target.split("/")
    try:
        signal = resolve_autoscaler(KubeReader(), pa_ns, pa_name)
    except ProvenanceRefused as e:
        logger.error(f"Not training for {target}: {e}")
        sys.exit(1)
    except LookupFailed as e:
        logger.error(f"Could not read {target} from the Kubernetes API: {e}")
        sys.exit(1)
    logger.info(f"Target {target}: {signal.namespace}/{signal.name}, query sha256 {signal.sha256[:12]}, "
                f"generation {signal.generation}")
    app_config = {
        "name": signal.name,
        "namespace": signal.namespace,
        "workload_name": signal.name,
        "baseline_rpm": int(os.environ.get("TRAINING_BASELINE_RPM", "60000")),
    }

    logger.info("Application Configuration:")
    for key, value in app_config.items():
        logger.info(f"  {key}: {value}")
    logger.info("")

    # Training parameters
    hours = int(os.environ.get("TRAINING_HOURS", "168"))  # 7 days of data by default
    epochs = int(os.environ.get("TRAINING_EPOCHS", "50"))
    # SMOKE-TEST ONLY: a shorter input window lets the whole train -> save -> load -> forecast pipeline
    # be exercised on a few hours of data. The benchmark model always uses the default (144 = 24 h);
    # the API serves whatever window the artifact carries, so never point the real API at a smoke model.
    sequence_length = int(os.environ.get("TRAINING_SEQUENCE_LENGTH", "144"))
    if sequence_length != 144:
        logger.warning("TRAINING_SEQUENCE_LENGTH=%d: smoke-test setting, not the benchmark model", sequence_length)
    # Role: "benchmark" (default) enforces the validity mask's history start and publishes to MODEL_DIR;
    # "diagnostic" may use pre-history data and publishes under MODEL_DIR/diagnostic/, which the API never loads.
    role = os.environ.get("TRAINING_ROLE", "benchmark")
    if role not in ("benchmark", "diagnostic"):
        logger.error("TRAINING_ROLE must be benchmark or diagnostic"); sys.exit(2)
    from data import gapfill
    mask = gapfill.load_mask(os.environ.get("VALIDITY_MASK"))
    fill = os.environ.get("GAP_FILL", "1") != "0"
    logger.info("Role: %s; validity mask: %s (version %s, %d interval(s), history start %s); bounded gap fill: %s",
                role, mask.get("source"), mask.get("version"), len(mask.get("intervals", [])), mask.get("benchmark_history_start"), fill)

    logger.info(f"Training Parameters:")
    logger.info(f"  Historical data: {hours} hours ({hours // 24} days)")
    logger.info(f"  Training epochs: {epochs}")
    logger.info("")

    # Model save directory - use MODEL_DIR env var if set (for K8s), fallback to local path
    model_dir_env = os.environ.get("MODEL_DIR")
    if model_dir_env:
        model_dir = Path(model_dir_env)
        logger.info(f"  Using MODEL_DIR from environment: {model_dir}")
    else:
        model_dir = Path(__file__).parent.parent / "models" / "trained"
        logger.info(f"  Using local model directory: {model_dir}")
    if role == "diagnostic":
        model_dir = model_dir / "diagnostic"
        logger.warning("Diagnostic role: artifact goes to %s and is never loaded by the API", model_dir)
    model_dir.mkdir(parents=True, exist_ok=True)
    logger.info("")

    # Delete leftover CPU/Memory models (idempotent)
    for pattern in ["lstm_*_cpu.pkl", "lstm_*_memory.pkl"]:
        for f in model_dir.glob(pattern):
            logger.info(f"Removing unused model: {f}")
            f.unlink()

    # The previous training's blend-selection evidence counts only if it was produced for the same autoscaler,
    # target, query and contract.
    key = model_key(signal.namespace, signal.name, signal.metric)
    try:
        # Held until this process exits: covers the candidate's creation, validation, publication and sidecar.
        publication_lock = acquire_publication_lock(model_dir, key)  # noqa: F841 (kept open on purpose)
    except TimeoutError as e:
        logger.error(str(e))
        sys.exit(1)
    previous_meta = previous_evidence(artifact_paths(model_dir, key)[1], signal)

    # Train requests model with atomic write
    try:
        result = train_requests_only(
            vm_url=vm_url,
            namespace=app_config["namespace"],
            workload_name=app_config["workload_name"],
            app_name=app_config["name"],
            baseline_rpm=app_config["baseline_rpm"],
            hours=hours,
            model_dir=model_dir,
            epochs=epochs,
            sequence_length=sequence_length,
            mask=mask,
            role=role,
            fill=fill,
            query=signal.query,
            artifact_key=key,
            previous_meta=previous_meta,
        )

        if result.get("skipped"):
            logger.info(f"Training skipped (not an error): {result.get('error')}")
            sys.exit(0)
        if not result.get("success"):
            logger.error(f"Training failed: {result.get('error')}")
            sys.exit(1)

        # Sanity check: load the .tmp model and validate predictions
        tmp_path = result.get("tmp_model_path")
        model_path = result.get("model_path")

        if tmp_path:
            import joblib
            import numpy as np
            tmp_path = Path(tmp_path)
            logger.info(f"Running sanity check on {tmp_path}")

            try:
                test_model = joblib.load(tmp_path)
                test_pred = test_model.predict(steps_ahead=6)
                predictions = test_pred.get("predictions", [])

                # Validate predictions
                if len(predictions) == 0:
                    raise ValueError("No predictions returned")
                if any(np.isnan(v) for v in predictions):
                    raise ValueError(f"NaN values in predictions: {predictions}")
                if all(v == 0 for v in predictions):
                    raise ValueError(f"All-zero predictions: {predictions}")
                for v in predictions:
                    if v < 0 or v > 1_000_000:
                        raise ValueError(f"Prediction {v} outside sanity range [0, 1000000]")

                logger.info(f"Sanity check passed: predictions={[round(v, 2) for v in predictions]}")

            except Exception as e:
                logger.error(f"Sanity check FAILED: {e}")
                tmp_path.unlink(missing_ok=True)
                sys.exit(1)

            # Atomic rename of this attempt's private candidate; the digest is the candidate's own.
            final_path = Path(model_path)
            artifact_sha256 = publish_candidate(tmp_path, final_path)
            logger.info(f"Published {tmp_path.name} -> {final_path.name} (sha256 {artifact_sha256[:12]})")
        else:
            logger.warning("No tmp_model_path in result, model was saved directly")
            final_path = Path(model_path)
            artifact_sha256 = _sha256_file(final_path)

        # Provenance sidecar (read by the API and reported to the operator): what the artifact was trained on, where
        # the splits fall, the query it was trained for and the artifact's own digest. The API loads the pair only
        # when the sidecar's digest matches the artifact's bytes.
        meta = {
            "artifact": final_path.name,
            "artifact_sha256": artifact_sha256,
            "artifact_bytes": final_path.stat().st_size,
            "trained_at": result.get("trained_at"),
            "training_cutoff": result.get("training_cutoff"),
            "data_start": result.get("data_start"),
            "train_end": result.get("train_end"),
            "test_start": result.get("test_start"),
            "sequence_length": result.get("sequence_length"),
            "steps_ahead": result.get("steps_ahead"),
            "epochs_requested": result.get("epochs_requested"),
            "data_points": result.get("data_points"),
            "train_points": result.get("train_points"),
            "test_points": result.get("test_points"),
            "model_metadata": result.get("model_metadata"),
            "evaluation_metrics": result.get("evaluation_metrics"),
            "evaluation_before_selection": result.get("evaluation_before_selection"),
            "blend_selection": result.get("blend_selection"),
            "preflight": result.get("preflight"),
            "workload": app_config["workload_name"],
            **provenance_fields(signal, pa_ns, pa_name),
            "training_hours_requested": hours,
            "image": os.environ.get("IMAGE_REF", ""),
            "git_commit": os.environ.get("GIT_COMMIT", ""),
            "smoke_test": sequence_length != 144,
            "role": role,
            "validity_mask": (result.get("preflight") or {}).get("mask"),
            "gap_fill": (result.get("preflight") or {}).get("gap_fill"),
            "imputed_slots": {"total": result.get("imputed_slots_total"), "train": result.get("imputed_slots_train"), "test": result.get("imputed_slots_test")},
        }
        meta_tmp = final_path.with_name(f"{final_path.stem}.meta.json.{os.getpid()}.tmp")   # private to this attempt
        with open(meta_tmp, "w") as fh:
            json.dump(meta, fh, indent=2, default=str)
        os.rename(str(meta_tmp), str(final_path.with_suffix(".meta.json")))
        logger.info(f"Provenance written: {final_path.with_suffix('.meta.json')} sha256={meta['artifact_sha256']}")

        # Print results
        logger.info("")
        logger.info("=" * 80)
        logger.info("Training Results")
        logger.info("=" * 80)

        req_info = result
        logger.info(f"Requests Model Trained Successfully")
        logger.info(f"  Model saved: {result.get('model_path')}")
        logger.info(f"  Training data points: {result.get('data_points')}")
        ev = result.get('evaluation_metrics') or {}
        if ev.get('rmse') is None:
            logger.info(f"  Evaluation: {ev.get('evaluation', 'unavailable')}")
        else:
            logger.info(f"  RMSE: {ev['rmse']:.4f}")
            logger.info(f"  MAE: {ev['mae']:.4f}")

        # JSON summary line (peak RSS from the kernel's accounting: exact, no sampler needed)
        training_time = round(time.time() - start_time, 1)
        try:
            import resource
            peak_rss_mb = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)  # Linux: KiB
        except Exception:
            peak_rss_mb = None
        summary = {
            "status": "success",
            "model_path": str(result.get("model_path", "")),
            "data_points": result.get("data_points", 0),
            "rmse": ev.get("rmse"),
            "mae": ev.get("mae"),
            "evaluation": ev.get("evaluation", "ok" if ev.get("rmse") is not None else "unavailable"),
            "scored": ev.get("scored"),
            "network_only_mae": (ev.get("network_only") or {}).get("mae"),
            "blend": (result.get("blend_selection") or {}).get("chosen"),
            "training_cutoff": result.get("training_cutoff"),
            "artifact_sha256": meta["artifact_sha256"] if tmp_path else None,
            "sequence_length": sequence_length,
            "training_time_seconds": training_time,
            "peak_rss_mb": peak_rss_mb,
            "finished_at": datetime.utcnow().isoformat() + "Z"
        }
        print(json.dumps(summary))

        sys.exit(0)

    except SystemExit:
        raise
    except Exception as e:
        logger.error(f"Training failed with error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
