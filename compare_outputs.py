import glob
import os
import sys

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

REPO_DIR = os.path.dirname(os.path.abspath(__file__))


def summarize(folder):
    """Schema, row count, fingerprint and speed-per-hour of one output folder.
    Reads 1,000,000 rows at a time, so memory use stays small."""
    files = sorted(glob.glob(os.path.join(folder, "*.parquet")))
    if not files:
        sys.exit(f"No parquet files in {folder}: run the pipeline first.")
    schema = [(f.name, str(f.type)) for f in pq.ParquetFile(files[0]).schema_arrow]
    rows, hash_sum, hash_xor = 0, np.uint64(0), np.uint64(0)
    speed_sum, speed_cnt = np.zeros(24), np.zeros(24)
    for path in files:
        for batch in pq.ParquetFile(path).iter_batches(batch_size=1_000_000):
            columns = {}
            for name, column in zip(batch.schema.names, batch.columns):
                if pa.types.is_timestamp(column.type):        # timestamp -> microseconds as integer
                    column = column.cast(pa.int64())
                elif pa.types.is_date32(column.type):         # date -> days as integer
                    column = column.cast(pa.int32())
                elif pa.types.is_string(column.type) or pa.types.is_large_string(column.type):
                    column = column.dictionary_encode()       # -> pandas categorical: hashes much faster
                columns[name] = column.to_pandas()
            frame = pd.DataFrame(columns)
            hashes = pd.util.hash_pandas_object(frame, index=False).to_numpy(dtype=np.uint64)  # one hash per row
            with np.errstate(over="ignore"):                  # wrap-around on overflow is intended
                hash_sum = hash_sum + hashes.sum(dtype=np.uint64)
            hash_xor = hash_xor ^ np.bitwise_xor.reduce(hashes)
            rows += len(frame)
            hours = frame["pickup_hour"].to_numpy()
            speed_sum += np.bincount(hours, weights=frame["avg_speed_mph"].to_numpy(), minlength=24)
            speed_cnt += np.bincount(hours, minlength=24)
    return {"files": len(files), "schema": schema, "rows": rows,
            "fingerprint": (int(hash_sum), int(hash_xor)),
            "speed_per_hour": speed_sum / np.maximum(speed_cnt, 1)}


def main():
    spark = summarize(os.path.join(REPO_DIR, "output", "spark"))
    ray_ = summarize(os.path.join(REPO_DIR, "output", "ray"))

    checks = {
        "schema": spark["schema"] == ray_["schema"],
        "row count": spark["rows"] == ray_["rows"],
        "fingerprint": spark["fingerprint"] == ray_["fingerprint"],
    }
    print(f"{'column':<24s}{'spark':<16s}{'ray':<16s}")
    for (name, s_type), (_, r_type) in zip(spark["schema"], ray_["schema"]):
        print(f"{name:<24s}{s_type:<16s}{r_type:<16s}")
    print(f"\nrows        spark: {spark['rows']:,} in {spark['files']} files | ray: {ray_['rows']:,} in {ray_['files']} files")
    print(f"fingerprint spark: {spark['fingerprint']}")
    print(f"fingerprint ray  : {ray_['fingerprint']}")
    print("\naverage speed (mph) per pick-up hour")
    print("hour  " + " ".join(f"{h:>5d}" for h in range(24)))
    print("spark " + " ".join(f"{v:5.1f}" for v in spark["speed_per_hour"]))
    print("ray   " + " ".join(f"{v:5.1f}" for v in ray_["speed_per_hour"]))
    print()
    for name, ok in checks.items():
        print(f"{name:<12s}: {'IDENTICAL' if ok else 'DIFFERENT'}")
    print("RESULT: " + ("PARITY CONFIRMED" if all(checks.values()) else "OUTPUTS DIFFER"))
    sys.exit(0 if all(checks.values()) else 1)


if __name__ == "__main__":
    main()
