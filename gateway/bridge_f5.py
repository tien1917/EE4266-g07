#!/usr/bin/env python3
"""
EE4266 - Group g07 - Linux Gateway Bridge F5 (Phiên bản 3)
- CoAP Server (UDP :5683):
    + POST /telemetry:
        (1) Trùng (peer, mid) -> gửi lại phản hồi cũ, không đưa vào hàng đợi lần nữa.
        (2) Đưa vào hàng đợi FIFO SQLite (tối đa 500 mẫu) trước khi trả 2.04 Changed.
            Ước lượng send_fail (coap_send_fail_count) khi phát hiện hụt seq theo luồng (run, dev, boot).
    + GET  /time: trả epoch_ms để ESP32 đồng bộ thời gian.
- Hàng đợi FIFO bền vững SQLite (gateway_bridge_f5.db):
    + Tối đa 500 mẫu; đầy thì xóa mẫu cũ nhất, tăng drop_count, ghi DROPPED_OVERFLOW.
    + Publish MQTT theo thứ tự FIFO (dữ liệu tồn đọng đi trước dữ liệu mới).
    + Chỉ xóa mẫu khỏi hàng đợi khi nhận PUBACK (với QoS > 0) hoặc sau khi gửi thành công (với QoS 0).
- Ghi nhật ký vòng đời ra bridge_lifecycle.csv:
    msg_key, topic, t_accept, t_pub_submit, t_puback, pub_attempts, status
- Ghi tổng kết send_fail & drop_count ra file .txt cùng thư mục khi dừng (gateway_send_fail_summary.txt).
"""

import argparse
import asyncio
import csv
import json
import logging
import os
import signal
import sqlite3
import time
from typing import Dict, Optional, Tuple

import aiocoap
import aiocoap.resource as resource
from aiocoap.numbers.codes import Code
from aiocoap.numbers.media_types import MediaType
import paho.mqtt.client as mqtt

# ============================================================================
# CẤU HÌNH MẶC ĐỊNH
# ============================================================================
COAP_BIND_IP = "0.0.0.0"
COAP_PORT = 5683

ESP32_IP = "10.42.0.254"
MQTT_BROKER_IP = "192.168.100.2"
MQTT_BROKER_PORT = 1883
MQTT_USER = "group7"
MQTT_PASS = "1234567"

TOPIC_TELEMETRY = "ee4266/g07/esp32-1/sensor/temp"
TOPIC_CMD_LED = "ee4266/g07/esp32-1/cmd/led"
TOPIC_CMD_LED_ACK = "ee4266/g07/esp32-1/cmd/led/ack"
TOPIC_STATUS = "ee4266/g07/esp32-1/status"

MAX_QUEUE_SIZE = 500
DEVICE_OFFLINE_TIMEOUT_S = 10.0

DB_FILE = "gateway_bridge_f5.db"
LIFECYCLE_CSV = "bridge_lifecycle.csv"
SUMMARY_TXT_FILE = "gateway_send_fail_summary.txt"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s.%(msecs)03d [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("BRIDGE_F5_V3")


def now_ms() -> int:
    return int(time.time() * 1000)


# ============================================================================
# LỚP QUẢN LÝ HÀNG ĐỢI FIFO BỀN VỮNG SQLITE & LOG VÒNG ĐỜI CSV
# ============================================================================
class PersistentQueueDB:
    def __init__(self, db_path: str, csv_path: str, max_size: int = MAX_QUEUE_SIZE):
        self.db_path = db_path
        self.csv_path = csv_path
        self.max_size = max_size
        self.conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_db()
        self._init_csv()

    def _init_db(self) -> None:
        cur = self.conn.cursor()
        cur.execute("PRAGMA journal_mode=WAL;")
        cur.execute("PRAGMA synchronous=NORMAL;")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS fifo_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                msg_key TEXT UNIQUE NOT NULL,
                topic TEXT NOT NULL,
                payload TEXT NOT NULL,
                qos INTEGER NOT NULL,
                t_accept INTEGER NOT NULL,
                t_pub_submit INTEGER,
                t_puback INTEGER,
                pub_attempts INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS lifecycle_log (
                msg_key TEXT PRIMARY KEY,
                topic TEXT NOT NULL,
                t_accept INTEGER NOT NULL,
                t_pub_submit INTEGER,
                t_puback INTEGER,
                pub_attempts INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL
            )
            """
        )
        self.conn.commit()

    def _init_csv(self) -> None:
        file_exists = os.path.exists(self.csv_path) and os.path.getsize(self.csv_path) > 0
        if not file_exists:
            with open(self.csv_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow([
                    "msg_key",
                    "topic",
                    "t_accept",
                    "t_pub_submit",
                    "t_puback",
                    "pub_attempts",
                    "status",
                ])

    def sync_csv_row(self, msg_key: str) -> None:
        cur = self.conn.cursor()
        row = cur.execute(
            """
            SELECT msg_key, topic, t_accept, t_pub_submit, t_puback, pub_attempts, status
            FROM lifecycle_log WHERE msg_key = ?
            """,
            (msg_key,),
        ).fetchone()
        if not row:
            return

        rows: list[list[str]] = []
        found = False
        if os.path.exists(self.csv_path):
            with open(self.csv_path, "r", newline="", encoding="utf-8") as f:
                reader = csv.reader(f)
                header = next(reader, None)
                if header:
                    rows.append(header)
                for r in reader:
                    if r and r[0] == msg_key:
                        rows.append([
                            str(row["msg_key"]),
                            str(row["topic"]),
                            "" if row["t_accept"] is None else str(row["t_accept"]),
                            "" if row["t_pub_submit"] is None else str(row["t_pub_submit"]),
                            "" if row["t_puback"] is None else str(row["t_puback"]),
                            str(row["pub_attempts"]),
                            str(row["status"]),
                        ])
                        found = True
                    else:
                        rows.append(r)

        if not found:
            if not rows:
                rows.append([
                    "msg_key",
                    "topic",
                    "t_accept",
                    "t_pub_submit",
                    "t_puback",
                    "pub_attempts",
                    "status",
                ])
            rows.append([
                str(row["msg_key"]),
                str(row["topic"]),
                "" if row["t_accept"] is None else str(row["t_accept"]),
                "" if row["t_pub_submit"] is None else str(row["t_pub_submit"]),
                "" if row["t_puback"] is None else str(row["t_puback"]),
                str(row["pub_attempts"]),
                str(row["status"]),
            ])

        with open(self.csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerows(rows)

    def queue_size(self) -> int:
        cur = self.conn.cursor()
        r = cur.execute("SELECT COUNT(*) AS cnt FROM fifo_queue").fetchone()
        return int(r["cnt"]) if r else 0

    def enqueue_fifo(
        self,
        msg_key: str,
        topic: str,
        payload: str,
        qos: int,
        t_accept: int,
    ) -> Tuple[bool, int]:
        """
        Đưa mẫu vào hàng đợi FIFO. Nếu đủ 500 mẫu thì xóa mẫu cũ nhất,
        tăng dropped_in_call và cập nhật trạng thái DROPPED_OVERFLOW.
        Trả về (inserted, dropped_in_call).
        """
        dropped_in_call = 0
        cur = self.conn.cursor()

        # Nếu đã từng ghi nhận trong lifecycle_log thì không chèn trùng
        existing_log = cur.execute(
            "SELECT msg_key FROM lifecycle_log WHERE msg_key = ?", (msg_key,)
        ).fetchone()
        if existing_log:
            return False, 0

        while self.queue_size() >= self.max_size:
            oldest = cur.execute(
                "SELECT id, msg_key FROM fifo_queue ORDER BY id ASC LIMIT 1"
            ).fetchone()
            if not oldest:
                break
            cur.execute("DELETE FROM fifo_queue WHERE id = ?", (oldest["id"],))
            cur.execute(
                "UPDATE lifecycle_log SET status = 'DROPPED_OVERFLOW' WHERE msg_key = ?",
                (oldest["msg_key"],),
            )
            dropped_in_call += 1
            log.warning(
                f"[QUEUE FULL {self.max_size}] Bỏ mẫu cũ nhất msg_key={oldest['msg_key']} -> DROPPED_OVERFLOW"
            )

        cur.execute(
            """
            INSERT INTO fifo_queue
                (msg_key, topic, payload, qos, t_accept, t_pub_submit, t_puback, pub_attempts, status)
            VALUES (?, ?, ?, ?, ?, NULL, NULL, 0, 'ACCEPTED')
            """,
            (msg_key, topic, payload, qos, t_accept),
        )
        cur.execute(
            """
            INSERT OR IGNORE INTO lifecycle_log
                (msg_key, topic, t_accept, t_pub_submit, t_puback, pub_attempts, status)
            VALUES (?, ?, ?, NULL, NULL, 0, 'ACCEPTED')
            """,
            (msg_key, topic, t_accept),
        )
        self.conn.commit()
        self.sync_csv_row(msg_key)
        return True, dropped_in_call

    def peek_oldest(self) -> Optional[sqlite3.Row]:
        cur = self.conn.cursor()
        return cur.execute("SELECT * FROM fifo_queue ORDER BY id ASC LIMIT 1").fetchone()

    def mark_pub_submit(self, row_id: int, msg_key: str, t_submit: int) -> None:
        cur = self.conn.cursor()
        cur.execute(
            """
            UPDATE fifo_queue
            SET t_pub_submit = COALESCE(t_pub_submit, ?),
                pub_attempts = pub_attempts + 1,
                status = 'PUB_SUBMITTED'
            WHERE id = ?
            """,
            (t_submit, row_id),
        )
        cur.execute(
            """
            UPDATE lifecycle_log
            SET t_pub_submit = COALESCE(t_pub_submit, ?),
                pub_attempts = pub_attempts + 1,
                status = 'PUB_SUBMITTED'
            WHERE msg_key = ?
            """,
            (t_submit, msg_key),
        )
        self.conn.commit()
        self.sync_csv_row(msg_key)

    def confirm_and_delete(self, row_id: int, msg_key: str, t_ack: int) -> None:
        cur = self.conn.cursor()
        cur.execute("DELETE FROM fifo_queue WHERE id = ?", (row_id,))
        cur.execute(
            """
            UPDATE lifecycle_log
            SET t_puback = ?,
                status = 'ACKED'
            WHERE msg_key = ?
            """,
            (t_ack, msg_key),
        )
        self.conn.commit()
        self.sync_csv_row(msg_key)

    def close(self) -> None:
        self.conn.close()


# ============================================================================
# ĐIỀU PHỐI BRIDGE F5 V3
# ============================================================================
class BridgeF5Controller:
    def __init__(self, qos: int, summary_path: str = SUMMARY_TXT_FILE):
        self.qos = qos
        self.summary_path = summary_path
        self.db = PersistentQueueDB(DB_FILE, LIFECYCLE_CSV, MAX_QUEUE_SIZE)

        # (peer_str, mid) -> (response_code, response_payload_bytes)
        self.peer_mid_cache: Dict[Tuple[str, int], Tuple[Code, bytes]] = {}

        # Theo dõi chuỗi seq theo từng luồng (run, dev, boot) để ước lượng send_fail từ Gateway
        self.last_seq_by_stream: Dict[Tuple[str, str, int], int] = {}
        self.coap_send_fail_count: int = 0

        self.drop_count: int = 0
        self.accepted_count: int = 0
        self.acked_count: int = 0
        self.dup_count: int = 0

        self.last_seen_ts: float = 0.0
        self.device_online: bool = False

        self.inflight_row_id: Optional[int] = None
        self.inflight_msg_key: Optional[str] = None
        self.inflight_mid: Optional[int] = None
        self.inflight_submit_ts: float = 0.0

        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.coap_ctx: Optional[aiocoap.Context] = None
        self.mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="linux-gateway-f5-v3")
        self.mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)
        self.mqtt_client.will_set(TOPIC_STATUS, payload="offline", qos=1, retain=True)
        self.mqtt_client.on_connect = self._on_mqtt_connect
        self.mqtt_client.on_disconnect = self._on_mqtt_disconnect
        self.mqtt_client.on_publish = self._on_mqtt_publish
        self.mqtt_client.on_message = self._on_mqtt_message
        self.mqtt_connected = False

    def start_mqtt(self) -> None:
        self.mqtt_client.connect_async(MQTT_BROKER_IP, MQTT_BROKER_PORT, keepalive=30)
        self.mqtt_client.loop_start()

    def stop_mqtt(self) -> None:
        try:
            self.mqtt_client.publish(TOPIC_STATUS, payload="offline", qos=1, retain=True)
        except Exception:
            pass
        self.mqtt_client.loop_stop()
        self.mqtt_client.disconnect()

    def write_summary_txt(self) -> None:
        q_rem = self.db.queue_size()
        line = (
            f"timestamp={time.strftime('%Y-%m-%d %H:%M:%S')} | "
            f"qos={self.qos} | "
            f"accepted={self.accepted_count} | "
            f"acked={self.acked_count} | "
            f"dup={self.dup_count} | "
            f"drop_count={self.drop_count} | "
            f"coap_send_fail_est={self.coap_send_fail_count} | "
            f"fifo_remaining={q_rem}\n"
        )
        with open(self.summary_path, "a", encoding="utf-8") as f:
            f.write(line)
        log.info(f"[SUMMARY TXT] Đã ghi tổng kết vào '{self.summary_path}': {line.strip()}")

    def _on_mqtt_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code == 0 or str(reason_code) == "Success":
            self.mqtt_connected = True
            log.info(f"[MQTT OK] Đã kết nối Broker {MQTT_BROKER_IP}:{MQTT_BROKER_PORT} (QoS={self.qos})")
            client.subscribe(TOPIC_CMD_LED, qos=1)
        else:
            self.mqtt_connected = False
            log.warning(f"[MQTT FAIL] Kết nối thất bại: reason_code={reason_code}")

    def _on_mqtt_disconnect(self, client, userdata, disconnect_flags, reason_code, properties=None):
        self.mqtt_connected = False
        self.inflight_row_id = None
        self.inflight_msg_key = None
        self.inflight_mid = None
        log.warning(f"[MQTT DISCONNECT] Mất kết nối Broker (reason_code={reason_code})")

    def _on_mqtt_publish(self, client, userdata, mid, reason_code=None, properties=None):
        if self.inflight_mid is not None and mid == self.inflight_mid:
            row_id = self.inflight_row_id
            msg_key = self.inflight_msg_key
            self.inflight_row_id = None
            self.inflight_msg_key = None
            self.inflight_mid = None
            if row_id is not None and msg_key is not None:
                t_ack = now_ms()
                self.db.confirm_and_delete(row_id, msg_key, t_ack)
                self.acked_count += 1
                log.info(f"[PUBACK] msg_key={msg_key} | t_puback={t_ack} | Đã xóa khỏi FIFO")

    def _on_mqtt_message(self, client, userdata, msg):
        if msg.topic == TOPIC_CMD_LED:
            payload_str = msg.payload.decode("utf-8", errors="replace")
            log.info(f"[MQTT CMD] Nhận lệnh trên '{msg.topic}': {payload_str}")
            if self.loop and not self.loop.is_closed():
                asyncio.run_coroutine_threadsafe(
                    self._forward_led_to_esp32(payload_str), self.loop
                )

    async def _forward_led_to_esp32(self, payload_str: str) -> None:
        if not self.coap_ctx:
            return
        try:
            req = aiocoap.Message(
                code=Code.PUT,
                payload=payload_str.encode("utf-8"),
                uri=f"coap://{ESP32_IP}:{COAP_PORT}/actuator/led",
            )
            req.opt.content_format = MediaType.APPLICATION_JSON
            resp = await asyncio.wait_for(self.coap_ctx.request(req).response, timeout=3.0)
            ack_text = resp.payload.decode("utf-8", errors="replace") if resp.payload else ""
            log.info(f"[COAP ACTUATOR] ESP32 trả {resp.code}: {ack_text}")
            self.mqtt_client.publish(TOPIC_CMD_LED_ACK, payload=ack_text, qos=1, retain=False)
        except Exception as exc:
            log.warning(f"[COAP ACTUATOR ERR] Không gửi được lệnh xuống ESP32: {exc}")

    def handle_post_telemetry(self, peer_str: str, mid: int, raw_payload: bytes) -> Tuple[Code, bytes]:
        t_acc = now_ms()
        cache_key = (peer_str, mid)

        # (1) Trùng (peer, Message ID) -> gửi lại phản hồi cũ, không đưa vào hàng đợi lần nữa
        if cache_key in self.peer_mid_cache:
            self.dup_count += 1
            cached_code, cached_body = self.peer_mid_cache[cache_key]
            log.info(f"[DUP (peer,MID)] Trùng {cache_key} -> Trả lại {cached_code} (không enqueue)")
            return cached_code, cached_body

        payload_str = raw_payload.decode("utf-8", errors="replace").strip()
        run_id = "run0"
        dev_id = "esp32-1"
        boot = 0
        seq = 0

        try:
            obj = json.loads(payload_str)
            if isinstance(obj, dict):
                run_id = str(obj.get("run", run_id))
                dev_id = str(obj.get("dev", dev_id))
                boot = int(obj.get("boot", boot))
                seq = int(obj.get("seq", seq))
        except Exception:
            pass

        # Ước lượng send_fail từ phía Gateway khi thấy bước nhảy seq > prev_seq + 1
        stream_key = (run_id, dev_id, boot)
        if seq > 0:
            prev_seq = self.last_seq_by_stream.get(stream_key)
            if prev_seq is not None and seq > prev_seq + 1:
                missed = seq - prev_seq - 1
                self.coap_send_fail_count += missed
                log.warning(
                    f"[GATEWAY_SEND_FAIL_EST] stream={stream_key} | hụt seq {prev_seq + 1}..{seq - 1} "
                    f"(+{missed}) | coap_send_fail_est={self.coap_send_fail_count}"
                )
            self.last_seq_by_stream[stream_key] = seq

        self.last_seen_ts = time.monotonic()
        if not self.device_online:
            self.device_online = True
            self.mqtt_client.publish(TOPIC_STATUS, payload="online", qos=1, retain=True)
            log.info(f"[STATUS] {dev_id} -> ONLINE")

        msg_key = f"{run_id}_{dev_id}_{boot}_{seq}_{t_acc}" if seq == 0 else f"{run_id}_{dev_id}_{boot}_{seq}"

        # (2) Đưa vào hàng đợi FIFO trước khi trả 2.04 Changed
        inserted, dropped = self.db.enqueue_fifo(
            msg_key=msg_key,
            topic=TOPIC_TELEMETRY,
            payload=payload_str,
            qos=self.qos,
            t_accept=t_acc,
        )
        if dropped > 0:
            self.drop_count += dropped
            log.warning(f"[DROP COUNT] Tổng mẫu bị bỏ do tràn hàng đợi: drop_count={self.drop_count}")

        if inserted:
            self.accepted_count += 1
            log.info(
                f"[ACCEPT] msg_key={msg_key} | mid={mid} | t_accept={t_acc} | "
                f"fifo_len={self.db.queue_size()}/{MAX_QUEUE_SIZE}"
            )

        resp_body = b"2.04 Changed"
        self.peer_mid_cache[cache_key] = (Code.CHANGED, resp_body)
        if len(self.peer_mid_cache) > 4096:
            oldest_k = next(iter(self.peer_mid_cache))
            del self.peer_mid_cache[oldest_k]

        return Code.CHANGED, resp_body

    async def uplink_worker_loop(self) -> None:
        """(3) & (4) Publish MQTT theo thứ tự FIFO; chỉ xóa khi nhận PUBACK (với QoS > 0)."""
        while True:
            await asyncio.sleep(0.05)

            if not self.mqtt_connected:
                continue

            if self.inflight_row_id is not None:
                if time.monotonic() - self.inflight_submit_ts > 10.0:
                    log.warning(
                        f"[INFLIGHT TIMEOUT] msg_key={self.inflight_msg_key} chưa nhận PUBACK sau 10s, cho phép thử lại"
                    )
                    self.inflight_row_id = None
                    self.inflight_msg_key = None
                    self.inflight_mid = None
                else:
                    continue

            row = self.db.peek_oldest()
            if not row:
                continue

            row_id = int(row["id"])
            msg_key = str(row["msg_key"])
            topic = str(row["topic"])
            payload = str(row["payload"])
            qos = int(row["qos"])

            t_sub = now_ms()
            self.db.mark_pub_submit(row_id, msg_key, t_sub)

            info = self.mqtt_client.publish(topic, payload=payload, qos=qos, retain=False)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                log.warning(f"[PUB ERR] Không đẩy được msg_key={msg_key} (rc={info.rc})")
                continue

            log.info(f"[PUB_SUBMIT] msg_key={msg_key} | qos={qos} | mid={info.mid} | t_pub_submit={t_sub}")

            if qos == 0:
                self.db.confirm_and_delete(row_id, msg_key, t_sub)
                self.acked_count += 1
            else:
                self.inflight_row_id = row_id
                self.inflight_msg_key = msg_key
                self.inflight_mid = info.mid
                self.inflight_submit_ts = time.monotonic()

    async def watchdog_loop(self) -> None:
        while True:
            await asyncio.sleep(2.0)
            if self.device_online and (time.monotonic() - self.last_seen_ts > DEVICE_OFFLINE_TIMEOUT_S):
                self.device_online = False
                self.mqtt_client.publish(TOPIC_STATUS, payload="offline", qos=1, retain=True)
                log.warning(f"[STATUS] esp32-1 -> OFFLINE (không nhận gói > {DEVICE_OFFLINE_TIMEOUT_S}s)")


# ============================================================================
# TÀI NGUYÊN COAP (/telemetry VÀ /time)
# ============================================================================
class TelemetryResource(resource.Resource):
    def __init__(self, controller: BridgeF5Controller):
        super().__init__()
        self.controller = controller

    async def render_post(self, request: aiocoap.Message) -> aiocoap.Message:
        peer_str = str(request.remote)
        mid = request.mid if request.mid is not None else -1
        code, body = self.controller.handle_post_telemetry(peer_str, mid, request.payload or b"")
        return aiocoap.Message(code=code, payload=body)


class TimeResource(resource.Resource):
    async def render_get(self, request: aiocoap.Message) -> aiocoap.Message:
        ts_payload = json.dumps({"ts": now_ms()}).encode("utf-8")
        resp = aiocoap.Message(code=Code.CONTENT, payload=ts_payload)
        resp.opt.content_format = MediaType.APPLICATION_JSON
        return resp


async def run_bridge(qos: int, summary_path: str) -> None:
    controller = BridgeF5Controller(qos=qos, summary_path=summary_path)
    controller.loop = asyncio.get_running_loop()
    controller.start_mqtt()

    root = resource.Site()
    root.add_resource(["telemetry"], TelemetryResource(controller))
    root.add_resource(["time"], TimeResource())

    controller.coap_ctx = await aiocoap.Context.create_server_context(
        root, bind=(COAP_BIND_IP, COAP_PORT)
    )
    log.info(f"[COAP SERVER] Lắng nghe {COAP_BIND_IP}:{COAP_PORT} (/telemetry, /time)")

    stop_event = asyncio.Event()

    def _on_stop():
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            controller.loop.add_signal_handler(sig, _on_stop)
        except NotImplementedError:
            pass

    uplink_task = asyncio.create_task(controller.uplink_worker_loop())
    watchdog_task = asyncio.create_task(controller.watchdog_loop())

    try:
        await stop_event.wait()
    finally:
        uplink_task.cancel()
        watchdog_task.cancel()
        await asyncio.gather(uplink_task, watchdog_task, return_exceptions=True)

        controller.write_summary_txt()
        log.info(
            f"[STOP] accepted={controller.accepted_count} | acked={controller.acked_count} | "
            f"dup={controller.dup_count} | drop_count={controller.drop_count} | "
            f"coap_send_fail_est={controller.coap_send_fail_count}"
        )

        controller.stop_mqtt()
        if controller.coap_ctx:
            await controller.coap_ctx.shutdown()
        controller.db.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="EE4266 Group g07 Linux Gateway Bridge F5 v3")
    parser.add_argument("--qos", type=int, choices=[0, 1, 2], default=1, help="MQTT QoS (0, 1, 2)")
    parser.add_argument(
        "--summary-file",
        type=str,
        default=SUMMARY_TXT_FILE,
        help="Tên file .txt lưu tổng kết send_fail & drop_count trong cùng thư mục",
    )
    args = parser.parse_args()
    asyncio.run(run_bridge(qos=args.qos, summary_path=args.summary_file))


if __name__ == "__main__":
    main()