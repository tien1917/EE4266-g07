#!/usr/bin/env python3
"""
EE4266 - Group g07 - Automated Experiment Runner (E1..E4, E6)
Chạy 1 lệnh cho toàn bộ 5 chế độ (B-Q0, B-Q1, B-Q2, A-NON, A-CON) hoặc từng chế độ lẻ.
Mỗi lượt tạo 1 thư mục riêng trong runs/<run_id>/ gồm:
  - run.json
  - source_esp32.log
  - bridge.log (+ bridge_lifecycle.csv, gateway_bridge_f5.db, gateway_send_fail_summary.txt)
  - raw_mqtt_log.csv (đã lọc riêng theo run_id)
  - wifi.pcap, eth.pcap
  - netem_cmd.txt
"""

import argparse
from datetime import datetime
import json
import os
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from typing import Any, Dict, List, Optional

ALL_MODES = ["B-Q0", "B-Q1", "B-Q2", "A-NON", "A-CON"]

MODE_CONFIG: Dict[str, Dict[str, Any]] = {
    "B-Q0": {"flow": "B", "qos": 0, "use_bridge": False, "wifi_bpf": "tcp port 1883"},
    "B-Q1": {"flow": "B", "qos": 1, "use_bridge": False, "wifi_bpf": "tcp port 1883"},
    "B-Q2": {"flow": "B", "qos": 2, "use_bridge": False, "wifi_bpf": "tcp port 1883"},
    "A-NON": {"flow": "A", "qos": 1, "use_bridge": True, "wifi_bpf": "udp port 5683"},
    "A-CON": {"flow": "A", "qos": 1, "use_bridge": True, "wifi_bpf": "udp port 5683"},
}


# ============================================================================
# 1. TIỆN ÍCH THỜI GIAN & GHI JSON NGUYÊN TỬ
# ============================================================================
def now_iso_and_ms() -> tuple[str, int]:
    dt = datetime.now().astimezone()
    return dt.isoformat(timespec="milliseconds"), int(time.time() * 1000)


def write_json_atomic(path: str, data: Dict[str, Any]) -> None:
    tmp_path = f"{path}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    os.replace(tmp_path, path)


# ============================================================================
# 2. ĐIỀU KHIỂN SUY GIẢM MẠNG TC NETEM (BƯỚC 3 & BƯỚC 7)
# ============================================================================
def extract_tc_dev(netem_cmd: str) -> Optional[str]:
    tokens = shlex.split(netem_cmd)
    for idx, tok in enumerate(tokens):
        if tok == "dev" and idx + 1 < len(tokens):
            return tokens[idx + 1]
    return None


def apply_netem(netem_cmd: str, netem_txt_path: str) -> bool:
    clean_cmd = netem_cmd.strip()
    with open(netem_txt_path, "w", encoding="utf-8") as f:
        f.write((clean_cmd if clean_cmd else "none") + "\n")

    if not clean_cmd or clean_cmd.lower() == "none":
        print("[STEP 3 - NETEM] none (không gây suy giảm).")
        return False

    print(f"[STEP 3 - NETEM] Áp dụng: {clean_cmd}")
    res = subprocess.run(clean_cmd, shell=True, text=True, capture_output=True)
    if res.returncode != 0:
        print(f"[NETEM WARN] Lệnh trả mã {res.returncode}: {res.stderr.strip()}")
        return False
    return True


def cleanup_netem(netem_cmd: str, applied: bool) -> None:
    if not applied:
        return
    dev = extract_tc_dev(netem_cmd)
    if not dev:
        print("[NETEM WARN] Không trích xuất được tên giao diện để xóa qdisc.")
        return
    del_cmd = ["tc", "qdisc", "del", "dev", dev, "root"]
    print(f"[STEP 7 - NETEM] Xóa netem trên {dev}...")
    res = subprocess.run(del_cmd, text=True, capture_output=True)
    if res.returncode != 0:
        print(f"[NETEM WARN] Không xóa được qdisc trên {dev}: {res.stderr.strip()}")


# ============================================================================
# 3. BẮT GÓI TIN HAI GIAO DIỆN MẠNG (TCPDUMP)
# ============================================================================
def start_tcpdump(iface: str, bpf_filter: str, pcap_path: str) -> Optional[subprocess.Popen]:
    if not iface:
        return None
    if shutil.which("tcpdump") is None:
        print("[TCPDUMP WARN] Không tìm thấy tcpdump trên hệ thống.")
        return None
    cmd = ["tcpdump", "-i", iface, "-U", "-w", pcap_path]
    if bpf_filter:
        cmd.extend(shlex.split(bpf_filter))
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    time.sleep(0.25)
    if proc.poll() is not None:
        err = proc.stderr.read().strip() if proc.stderr else ""
        print(f"[TCPDUMP WARN] Dừng sớm trên {iface}: {err}")
        return None
    print(f"[TCPDUMP] {iface} ({bpf_filter}) -> {pcap_path}")
    return proc


def stop_process(proc: Optional[subprocess.Popen], name: str, timeout: float = 5.0) -> None:
    if proc is None or proc.poll() is not None:
        return
    try:
        proc.send_signal(signal.SIGINT)
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    except Exception as exc:
        print(f"[{name} WARN] Lỗi khi dừng tiến trình: {exc}")


# ============================================================================
# 4. GIAO TIẾP UART ĐIỀU KHIỂN & THU LOG NGUỒN ESP32-C6
# ============================================================================
class SerialController:
    def __init__(self, port: str, baudrate: int):
        self.port = port
        self.baudrate = baudrate
        self.fd: Optional[int] = None

    def open(self) -> bool:
        if not self.port or not os.path.exists(self.port):
            return False
        subprocess.run(
            ["stty", "-F", self.port, str(self.baudrate), "raw", "-echo"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.fd = os.open(self.port, os.O_RDWR | os.O_NOCTTY | os.O_NONBLOCK)
        return True

    def send_start_trial(
        self, run_id: str, mode: str, warmup_s: int, num_samples: int, interval_ms: int
    ) -> bool:
        if self.fd is None:
            return False
        cmd_obj = {
            "cmd": "START_TRIAL",
            "run": run_id,
            "mode": mode,
            "warmup_s": warmup_s,
            "samples": num_samples,
            "interval_ms": interval_ms,
        }
        line = (json.dumps(cmd_obj, separators=(",", ":")) + "\n").encode("utf-8")
        os.write(self.fd, line)
        print(f"[SERIAL TX] Gửi lệnh tới ESP32: {line.decode().strip()}")
        return True

    def drain_to_file(self, out_file_obj) -> List[str]:
        lines: List[str] = []
        if self.fd is None:
            return lines
        try:
            chunk = os.read(self.fd, 4096)
            if chunk:
                text = chunk.decode("utf-8", errors="replace")
                out_file_obj.write(text)
                out_file_obj.flush()
                lines.extend(text.splitlines())
        except BlockingIOError:
            pass
        return lines

    def close(self) -> None:
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None


# ============================================================================
# 5. THU & LỌC RAW_MQTT_LOG.CSV THEO TỪNG RUN_ID
# ============================================================================
def filter_csv_by_run_id(csv_path: str, run_id: str) -> int:
    """Giữ lại tiêu đề và các dòng thuộc đúng run_id (hoặc run_id-warmup) của lượt này."""
    if not os.path.exists(csv_path):
        return 0
    valid_runs = {run_id, f"{run_id}-warmup"}
    kept_lines: List[str] = []
    matched_rows = 0

    with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
        header = f.readline()
        if header:
            kept_lines.append(header)
        for line in f:
            if any(f'"{r}"' in line or f",{r}," in line for r in valid_runs):
                kept_lines.append(line)
                matched_rows += 1

    with open(csv_path, "w", encoding="utf-8") as f:
        f.writelines(kept_lines)
    return matched_rows


def collect_logger_csv(
    dest_csv_path: str,
    run_id: str,
    local_logger_csv: str,
    remote_scp: str,
    ssh_key: str,
) -> tuple[bool, int]:
    fetched = False
    if local_logger_csv and os.path.exists(local_logger_csv):
        shutil.copy2(local_logger_csv, dest_csv_path)
        fetched = True
    elif remote_scp:
        cmd = ["scp", "-q"]
        if ssh_key:
            cmd.extend(["-i", ssh_key])
        cmd.extend([remote_scp, dest_csv_path])
        res = subprocess.run(cmd, text=True, capture_output=True)
        if res.returncode == 0 and os.path.exists(dest_csv_path):
            fetched = True
        else:
            print(f"[LOGGER WARN] SCP thất bại: {res.stderr.strip()}")

    if not fetched:
        if not os.path.exists(dest_csv_path):
            with open(dest_csv_path, "w", encoding="utf-8") as f:
                f.write("t_recv,topic,qos,dup,retain,payload\n")
        return False, 0

    matched = filter_csv_by_run_id(dest_csv_path, run_id)
    print(f"[LOGGER] Đã thu & lọc raw_mqtt_log.csv -> {matched} dòng thuộc {run_id}")
    return True, matched


# ============================================================================
# 6. BẢO VỆ CHỐNG XUNG ĐỘT GIỮA HAI CHẾ ĐỘ TEST
# ============================================================================
def is_bridge_queue_empty(run_dir: str) -> bool:
    db_path = os.path.join(run_dir, "gateway_bridge_f5.db")
    if not os.path.exists(db_path):
        return True
    try:
        conn = sqlite3.connect(db_path)
        cnt = conn.execute("SELECT COUNT(*) FROM fifo_queue").fetchone()[0]
        conn.close()
        return cnt == 0
    except Exception:
        return True


def is_network_quiet_1s(wifi_iface: str, eth_iface: str, coap_port: int, mqtt_port: int) -> bool:
    if shutil.which("tcpdump") is None or shutil.which("timeout") is None:
        time.sleep(1.0)
        return True

    bpf = f"port {coap_port} or port {mqtt_port}"
    for iface in (wifi_iface, eth_iface):
        if not iface:
            continue
        res = subprocess.run(
            ["timeout", "1", "tcpdump", "-i", iface, "-c", "1", "-nn", bpf],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        # timeout trả về 124 nghĩa là không có gói nào xuất hiện trong 1 giây
        if res.returncode != 124:
            return False
    return True


def wait_clean_between_modes(
    prev_run_dir: str,
    prev_use_bridge: bool,
    wifi_iface: str,
    eth_iface: str,
    coap_port: int,
    mqtt_port: int,
    min_quiet_s: int = 5,
    max_wait_s: int = 30,
) -> None:
    print(f"[GUARD] Kiểm tra điều kiện sạch giữa 2 chế độ (yên lặng >= {min_quiet_s}s, tối đa {max_wait_s}s)...")
    t0 = time.monotonic()
    quiet_streak = 0

    while (time.monotonic() - t0) < max_wait_s:
        q_empty = is_bridge_queue_empty(prev_run_dir) if prev_use_bridge else True
        net_quiet = is_network_quiet_1s(wifi_iface, eth_iface, coap_port, mqtt_port)

        if q_empty and net_quiet:
            quiet_streak += 1
            if quiet_streak >= min_quiet_s:
                print(f"[GUARD OK] Hàng đợi rỗng và mạng yên lặng {min_quiet_s}s liên tục.")
                return
        else:
            quiet_streak = 0

    print(f"[GUARD WARN] Hết {max_wait_s}s kiểm tra làm sạch, tiếp tục lượt kế tiếp.")


# ============================================================================
# 7. THỰC THI MỘT LƯỢT CHẠY CHUẨN 8 BƯỚC CHO 1 CHẾ ĐỘ
# ============================================================================
def run_single_mode(
    args: argparse.Namespace,
    mode: str,
    trial_index: int,
    total_trials: int,
    serial_ctrl: Optional[SerialController],
) -> tuple[str, bool]:
    cfg = MODE_CONFIG[mode]
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    run_id = f"{args.experiment}_{mode}_{stamp}"
    run_dir = os.path.join(args.runs_dir, run_id)
    os.makedirs(run_dir, exist_ok=True)

    print("\n" + "=" * 74)
    print(f"[{trial_index}/{total_trials}] LƯỢT CHẠY: {run_id} | Mode={mode} | Flow={cfg['flow']} | QoS={cfg['qos']}")
    print("=" * 74)

    start_iso, start_ms = now_iso_and_ms()
    run_json_path = os.path.join(run_dir, "run.json")
    run_meta: Dict[str, Any] = {
        "run_id": run_id,
        "experiment": args.experiment,
        "mode": mode,
        "flow": cfg["flow"],
        "use_bridge": cfg["use_bridge"],
        "qos": cfg["qos"],
        "status": "RUNNING",
        "start_time_iso": start_iso,
        "start_ts_ms": start_ms,
        "t_window_start_ms": None,
        "t_window_end_ms": None,
        "end_time_iso": None,
        "end_ts_ms": None,
        "duration_s": None,
        "protocol_params": {
            "warmup_s": args.warmup_s,
            "num_samples": args.samples,
            "sample_interval_ms": args.interval_ms,
            "drain_max_s": args.drain_max_s,
            "post_track_s": args.post_track_s,
            "min_quiet_s": args.min_quiet_s,
        },
        "netem_cmd": args.netem,
        "interfaces": {
            "wifi_iface": args.wifi_iface,
            "eth_iface": args.eth_iface,
        },
        "network": {
            "gateway_ip": args.gateway_ip,
            "esp32_ip": args.esp32_ip,
            "server_ip": args.server_ip,
            "coap_port": args.coap_port,
            "mqtt_port": args.mqtt_port,
        },
        "files": {
            "source_esp32_log": "source_esp32.log",
            "bridge_log": "bridge.log",
            "bridge_lifecycle_csv": "bridge_lifecycle.csv",
            "gateway_db": "gateway_bridge_f5.db",
            "gateway_summary_txt": "gateway_send_fail_summary.txt",
            "raw_mqtt_log": "raw_mqtt_log.csv",
            "wifi_pcap": "wifi.pcap",
            "eth_pcap": "eth.pcap",
            "netem_cmd_txt": "netem_cmd.txt",
        },
        "artifacts_status": {},
    }
    write_json_atomic(run_json_path, run_meta)

    netem_txt_path = os.path.join(run_dir, "netem_cmd.txt")
    wifi_pcap_path = os.path.join(run_dir, "wifi.pcap")
    eth_pcap_path = os.path.join(run_dir, "eth.pcap")
    bridge_log_path = os.path.join(run_dir, "bridge.log")
    source_log_path = os.path.join(run_dir, "source_esp32.log")
    raw_mqtt_path = os.path.join(run_dir, "raw_mqtt_log.csv")

    netem_applied = False
    wifi_pcap_proc: Optional[subprocess.Popen] = None
    eth_pcap_proc: Optional[subprocess.Popen] = None
    bridge_proc: Optional[subprocess.Popen] = None
    bridge_log_file = None
    source_log_file = open(source_log_path, "w", encoding="utf-8", buffering=1)
    final_status = "COMPLETED"

    try:
        # Bước 3: Đặt netem & bật bắt gói 2 giao diện
        netem_applied = apply_netem(args.netem, netem_txt_path)
        wifi_pcap_proc = start_tcpdump(args.wifi_iface, cfg["wifi_bpf"], wifi_pcap_path)
        eth_pcap_proc = start_tcpdump(args.eth_iface, f"tcp port {args.mqtt_port}", eth_pcap_path)

        # Bật Bridge F5 nếu là Luồng A (A-NON / A-CON)
        if cfg["use_bridge"]:
            bridge_abs = os.path.abspath(args.bridge_script)
            bridge_log_file = open(bridge_log_path, "w", encoding="utf-8", buffering=1)
            bridge_proc = subprocess.Popen(
                [
                    sys.executable,
                    bridge_abs,
                    "--qos",
                    str(cfg["qos"]),
                    "--summary-file",
                    "gateway_send_fail_summary.txt",
                ],
                cwd=run_dir,
                stdout=bridge_log_file,
                stderr=subprocess.STDOUT,
                text=True,
            )
            print(f"[BRIDGE] Đã bật bridge_f5.py (QoS={cfg['qos']})")
            time.sleep(1.0)
        else:
            with open(bridge_log_path, "w", encoding="utf-8") as bf:
                bf.write(f"# Mode {mode}: Luồng B MQTT trực tiếp tới {args.server_ip}:{args.mqtt_port}, không qua Bridge F5.\n")
            print(f"[BRIDGE] Bỏ qua (Luồng B trực tiếp {mode})")

        # Kích hoạt ESP32-C6
        sent_serial = False
        if serial_ctrl and serial_ctrl.fd is not None:
            sent_serial = serial_ctrl.send_start_trial(
                run_id=run_id,
                mode=mode,
                warmup_s=args.warmup_s,
                num_samples=args.samples,
                interval_ms=args.interval_ms,
            )

        if not sent_serial:
            source_log_file.write(f"# Thủ công: bật mode={mode}, run={run_id} trên ESP32-C6.\n")
            print(f"\n>>> BẬT CHẾ ĐỘ [{mode}] (run={run_id}) TRÊN ESP32-C6 RỒI NHẤN ENTER ĐỂ BẮT ĐẦU <<<")
            input()

        # Bước 4: Warm-up 10s
        print(f"[STEP 4 - WARMUP] Đang chạy warm-up {args.warmup_s}s ({run_id}-warmup)...")
        t_w0 = time.monotonic()
        while (time.monotonic() - t_w0) < args.warmup_s:
            if serial_ctrl:
                serial_ctrl.drain_to_file(source_log_file)
            time.sleep(0.1)

        # Bước 5: Sinh 200 mẫu @ 1 mẫu/s (mở cửa sổ nhận)
        _, t_win_start_ms = now_iso_and_ms()
        run_meta["t_window_start_ms"] = t_win_start_ms
        write_json_atomic(run_json_path, run_meta)

        gen_duration_s = args.samples * (args.interval_ms / 1000.0)
        print(
            f"[STEP 5 - GENERATE] Mở cửa sổ nhận (t_window_start_ms={t_win_start_ms}), "
            f"phát {args.samples} mẫu trong {gen_duration_s:.1f}s..."
        )
        t_g0 = time.monotonic()
        while (time.monotonic() - t_g0) < gen_duration_s:
            if serial_ctrl:
                serial_ctrl.drain_to_file(source_log_file)
            time.sleep(0.1)

        # Bước 6: Ngừng sinh mẫu & Drain tối đa 120s
        print(f"[STEP 6 - DRAIN] Chờ xả hàng đợi tối đa {args.drain_max_s}s...")
        t_d0 = time.monotonic()
        drain_done = False
        while (time.monotonic() - t_d0) < args.drain_max_s and not drain_done:
            if serial_ctrl:
                lines = serial_ctrl.drain_to_file(source_log_file)
                if any("TRIAL_DRAIN_DONE" in ln for ln in lines):
                    print("[STEP 6 - DRAIN] ESP32 báo TRIAL_DRAIN_DONE -> thoát drain sớm.")
                    drain_done = True
            elif (time.monotonic() - t_d0) >= 3.0:
                if cfg["use_bridge"] and is_bridge_queue_empty(run_dir):
                    print("[STEP 6 - DRAIN] FIFO Bridge đã rỗng -> thoát drain sớm.")
                    drain_done = True
            time.sleep(0.25)

        _, t_win_end_ms = now_iso_and_ms()
        run_meta["t_window_end_ms"] = t_win_end_ms
        write_json_atomic(run_json_path, run_meta)
        print(f"[WINDOW CLOSED] Đóng cửa sổ nhận tại t_window_end_ms={t_win_end_ms}")

        # Bước 7: Xóa netem trước khi theo dõi 30s
        cleanup_netem(args.netem, netem_applied)
        netem_applied = False

        # Bước 8: Theo dõi thêm 30s để bắt bản trùng & bản đến muộn
        print(f"[STEP 8 - POST TRACK] Theo dõi thêm {args.post_track_s}s bắt bản trùng & bản đến muộn...")
        t_p0 = time.monotonic()
        while (time.monotonic() - t_p0) < args.post_track_s:
            if serial_ctrl:
                serial_ctrl.drain_to_file(source_log_file)
            time.sleep(0.2)

    except KeyboardInterrupt:
        final_status = "STOPPED_BY_USER"
        raise
    finally:
        cleanup_netem(args.netem, netem_applied)
        stop_process(bridge_proc, "BRIDGE")
        if bridge_log_file:
            bridge_log_file.close()
        stop_process(wifi_pcap_proc, "WIFI_PCAP")
        stop_process(eth_pcap_proc, "ETH_PCAP")
        source_log_file.close()

        logger_ok, logger_rows = collect_logger_csv(
            dest_csv_path=raw_mqtt_path,
            run_id=run_id,
            local_logger_csv=args.local_logger_csv.strip(),
            remote_scp=args.remote_scp.strip(),
            ssh_key=args.ssh_key.strip(),
        )

        end_iso, end_ms = now_iso_and_ms()
        run_meta["status"] = final_status
        run_meta["end_time_iso"] = end_iso
        run_meta["end_ts_ms"] = end_ms
        run_meta["duration_s"] = round((end_ms - start_ms) / 1000.0, 3)
        run_meta["artifacts_status"] = {
            "run_json": os.path.exists(run_json_path),
            "source_esp32_log": os.path.exists(source_log_path),
            "bridge_log": os.path.exists(bridge_log_path),
            "bridge_lifecycle_csv": os.path.exists(os.path.join(run_dir, "bridge_lifecycle.csv")),
            "gateway_db": os.path.exists(os.path.join(run_dir, "gateway_bridge_f5.db")),
            "gateway_summary_txt": os.path.exists(os.path.join(run_dir, "gateway_send_fail_summary.txt")),
            "raw_mqtt_log_collected": logger_ok,
            "raw_mqtt_log_rows": logger_rows,
            "wifi_pcap": os.path.exists(wifi_pcap_path),
            "eth_pcap": os.path.exists(eth_pcap_path),
            "netem_cmd_txt": os.path.exists(netem_txt_path),
        }
        write_json_atomic(run_json_path, run_meta)
        print(f"[DONE] Hoàn tất {run_id} -> {run_dir}")

    return run_dir, cfg["use_bridge"]


def main() -> int:
    parser = argparse.ArgumentParser(description="EE4266-g07 Automated Experiment Runner (5 Modes)")
    parser.add_argument("--experiment", type=str, default="E1", help="Tên thí nghiệm (E1, E2, E3, E4, E6)")
    parser.add_argument(
        "--modes",
        nargs="+",
        choices=ALL_MODES,
        default=ALL_MODES,
        help="Danh sách chế độ chạy tuần tự (mặc định: B-Q0 B-Q1 B-Q2 A-NON A-CON)",
    )
    parser.add_argument("--runs-dir", type=str, default="runs")
    parser.add_argument("--bridge-script", type=str, default="bridge_f5.py")
    parser.add_argument("--netem", type=str, default="none", help="Lệnh tc netem hoặc 'none'")

    parser.add_argument("--warmup-s", type=int, default=10)
    parser.add_argument("--samples", type=int, default=200)
    parser.add_argument("--interval-ms", type=int, default=1000)
    parser.add_argument("--drain-max-s", type=int, default=120)
    parser.add_argument("--post-track-s", type=int, default=30)
    parser.add_argument("--min-quiet-s", type=int, default=5, help="Thời gian yên lặng tối thiểu giữa 2 chế độ")

    parser.add_argument("--wifi-iface", type=str, default="wlan0")
    parser.add_argument("--eth-iface", type=str, default="eth0")
    parser.add_argument("--gateway-ip", type=str, default="10.42.0.1")
    parser.add_argument("--esp32-ip", type=str, default="10.42.0.254")
    parser.add_argument("--server-ip", type=str, default="192.168.100.2")
    parser.add_argument("--coap-port", type=int, default=5683)
    parser.add_argument("--mqtt-port", type=int, default=1883)

    parser.add_argument("--serial-port", type=str, default="", help="Ví dụ /dev/ttyACM0 hoặc /dev/ttyUSB0")
    parser.add_argument("--baudrate", type=int, default=115200)
    parser.add_argument("--local-logger-csv", type=str, default="")
    parser.add_argument("--remote-scp", type=str, default="")
    parser.add_argument("--ssh-key", type=str, default="")

    args = parser.parse_args()

    serial_ctrl: Optional[SerialController] = None
    if args.serial_port.strip():
        sc = SerialController(args.serial_port.strip(), args.baudrate)
        if sc.open():
            serial_ctrl = sc
            print(f"[SERIAL] Đã mở cổng điều khiển ESP32: {args.serial_port}")
        else:
            print(f"[SERIAL WARN] Không mở được {args.serial_port}, sẽ chuyển sang nhắc bấm tay.")

    try:
        for idx, mode in enumerate(args.modes, start=1):
            prev_dir, prev_bridge = run_single_mode(args, mode, idx, len(args.modes), serial_ctrl)
            if idx < len(args.modes):
                wait_clean_between_modes(
                    prev_run_dir=prev_dir,
                    prev_use_bridge=prev_bridge,
                    wifi_iface=args.wifi_iface,
                    eth_iface=args.eth_iface,
                    coap_port=args.coap_port,
                    mqtt_port=args.mqtt_port,
                    min_quiet_s=args.min_quiet_s,
                )
    except KeyboardInterrupt:
        print("\n[ABORT] Đã dừng chuỗi thí nghiệm.")
    finally:
        if serial_ctrl:
            serial_ctrl.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())