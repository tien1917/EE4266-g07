#!/usr/bin/env python3
"""
Hậu xử lý, loại trùng & thống kê theo từng lượt chạy (run_id) trên Windows Server
Đặt cùng thư mục với logger_server.py và raw_mqtt_log.csv
Chạy: python analyze_dedup.py
Xuất: clean_dedup_dataset.csv + metrics_summary.json
"""

from collections import defaultdict
import csv
import json
import os
import statistics
import sys

RAW_LOG_FILE     = "raw_mqtt_log.csv"
CLEAN_OUT_FILE   = "clean_dedup_dataset.csv"
SUMMARY_OUT_FILE = "metrics_summary.json"
EXPECTED_SAMPLES = 200  # Số mẫu chuẩn mỗi lượt (sửa nếu chạy smoke-test ít mẫu hơn)


def percentile(sorted_vals, p):
    if not sorted_vals:
        return None
    k = (len(sorted_vals) - 1) * (p / 100.0)
    f = int(k)
    c = min(f + 1, len(sorted_vals) - 1)
    if f == c:
        return round(sorted_vals[f], 2)
    return round(sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f), 2)


def main():
    raw_path = sys.argv[1] if len(sys.argv) > 1 else RAW_LOG_FILE
    if not os.path.exists(raw_path):
        print(f"[ERR] Khong tim thay file log tho: {raw_path}")
        return

    seen_keys = set()
    total_raw = 0
    warmup_ignored = 0
    status_ignored = 0
    total_dup = 0
    clean_rows = []

    # Gom thống kê tách biệt cho từng run_id
    runs = defaultdict(lambda: {
        "seqs": set(),
        "latencies": [],
        "dup_count": 0,
        "topic": "",
        "qos_set": set(),
    })

    with open(raw_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            total_raw += 1
            t_recv = int(row["t_recv"])
            topic = row["topic"]
            qos = int(row["qos"])
            dup_flag = int(row["dup"])
            retain_flag = int(row["retain"])
            payload_str = row["payload"]

            try:
                data = json.loads(payload_str)
            except json.JSONDecodeError:
                continue

            run_id = str(data.get("run", ""))
            dev_id = str(data.get("dev", ""))
            boot = int(data.get("boot", 0))
            seq = int(data.get("seq", 0))
            ts_send = int(data.get("ts", 0))
            val = data.get("v", "")

            # 1. Bỏ qua gói warm-up, bản tin status (seq == 0 / retain == 1) và trạng thái IDLE
            if not run_id or run_id == "IDLE" or run_id.endswith("-warmup"):
                warmup_ignored += 1
                continue
            if seq <= 0 or retain_flag == 1 or topic.endswith("/status"):
                status_ignored += 1
                continue

            # 2. Loại trùng theo khóa chuẩn (topic, run, dev, boot, seq)
            unique_key = (topic, run_id, dev_id, boot, seq)
            if unique_key in seen_keys:
                total_dup += 1
                runs[run_id]["dup_count"] += 1
                continue
            seen_keys.add(unique_key)

            latency_ms = (t_recv - ts_send) if ts_send > 0 else None

            runs[run_id]["seqs"].add(seq)
            runs[run_id]["topic"] = topic
            runs[run_id]["qos_set"].add(qos)
            if latency_ms is not None:
                runs[run_id]["latencies"].append(latency_ms)

            clean_rows.append([
                t_recv, ts_send, latency_ms if latency_ms is not None else "",
                topic, qos, dup_flag, retain_flag,
                run_id, dev_id, boot, seq, val
            ])

    # Xuất tập dữ liệu sạch đã loại trùng
    with open(CLEAN_OUT_FILE, mode="w", newline="", encoding="utf-8") as f_out:
        writer = csv.writer(f_out)
        writer.writerow([
            "t_recv", "ts_send", "latency_ms", "topic", "qos",
            "dup_flag", "retain_flag", "run", "dev", "boot", "seq", "v"
        ])
        writer.writerows(clean_rows)

    # Tổng hợp chỉ số cho từng lượt run_id
    per_run_summary = {}
    print("=== KET QUA PHAN TICH & LOAI TRUNG TREN SERVER ===")
    print(f"Tong dong tho: {total_raw} | Bo qua warmup/IDLE: {warmup_ignored} | "
          f"Bo qua status: {status_ignored} | Trung bi loai: {total_dup} | Sach: {len(clean_rows)}\n")

    for r_id, st in runs.items():
        unique_cnt = len(st["seqs"])
        missing_seqs = sorted(set(range(1, EXPECTED_SAMPLES + 1)) - st["seqs"])
        pdr_pct = round((unique_cnt / EXPECTED_SAMPLES) * 100.0, 2)
        lat_sorted = sorted(st["latencies"])

        lat_stats = {
            "mean": round(statistics.mean(lat_sorted), 2) if lat_sorted else None,
            "p50": percentile(lat_sorted, 50),
            "p95": percentile(lat_sorted, 95),
            "max": max(lat_sorted) if lat_sorted else None,
        }

        per_run_summary[r_id] = {
            "topic": st["topic"],
            "mqtt_qos_received": sorted(list(st["qos_set"])),
            "expected_samples": EXPECTED_SAMPLES,
            "unique_received": unique_cnt,
            "dup_count": st["dup_count"],
            "missing_count": len(missing_seqs),
            "pdr_percent": pdr_pct,
            "latency_ms": lat_stats,
            "missing_seqs_preview": missing_seqs[:20],
        }

        print(f"[{r_id}] Nhan={unique_cnt}/{EXPECTED_SAMPLES} (PDR={pdr_pct}%) | "
              f"Trung={st['dup_count']} | Mat={len(missing_seqs)} | "
              f"Tre(ms): mean={lat_stats['mean']}, p95={lat_stats['p95']}, max={lat_stats['max']}")

    with open(SUMMARY_OUT_FILE, "w", encoding="utf-8") as sf:
        json.dump({
            "total_raw_rows": total_raw,
            "warmup_or_idle_ignored": warmup_ignored,
            "status_ignored": status_ignored,
            "total_dup_removed": total_dup,
            "total_clean_rows": len(clean_rows),
            "runs": per_run_summary,
        }, sf, indent=2, ensure_ascii=False)

    print(f"\nDa xuat: {CLEAN_OUT_FILE} va {SUMMARY_OUT_FILE}")


if __name__ == "__main__":
    main()