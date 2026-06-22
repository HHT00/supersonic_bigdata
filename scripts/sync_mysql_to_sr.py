
"""
MySQL → StarRocks 全量 + 增量同步脚本
用法：
    python mysql_to_starrocks.py --mode full --table sales_order
    python mysql_to_starrocks.py --mode incremental --table sales_order
"""

import argparse
import csv
import io
import gzip
import json
import logging
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import List, Dict, Any, Optional
import pymysql
import requests

#mysql配置

MYSQL_CONF = {
    "host": "127.0.0.1",
    "port": 3306,
    "user": "root",
    "password": "supersonic",
    "database": "biz_db",
    "charset": "utf8mb4",
    "cursorclass": pymysql.cursors.DictCursor,
}

#starrocks配置
STARROCKS_CONF = {
    "http_host": "127.0.0.1",
    "http_port": 8030,
    "user": "load_user",
    "password": "load123",
    "database": "demo",
}

#
SYNC_CONF = {
    "batch_size": 100_000,       # 每批行数
    "max_retries": 3,             # 最大重试
    "retry_delay": 5,              # 基础重试间隔（秒）
    "compress": True,              # 是否 Gzip
    "max_workers": 3,              # 并发线程数
    "max_filter_ratio": 0.1,       # 允许 10% 脏数据
    "state_file": "data/sync_state.json",  # 同步位点文件
}



#  日志配置
def setup_logger(name: str = "sync") -> logging.Logger:
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)

    # 控制台
    console = logging.StreamHandler(sys.stdout)
    console.setLevel(logging.INFO)
    console.setFormatter(logging.Formatter(
        "%(asctime)s [%(levelname)-8s] %(message)s"
    ))
    logger.addHandler(console)

    # 文件
    Path("logs").mkdir(exist_ok=True)
    file_handler = logging.FileHandler(
        f"logs/sync_{datetime.now().strftime('%Y%m%d')}.log",
        encoding="utf-8"
    )
    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(logging.Formatter(
        "%(asctime)s [%(levelname)-8s] %(message)s"
    ))
    logger.addHandler(file_handler)

    return logger


logger = setup_logger()


# ============================================================
#  同步器核心类
# ============================================================
class StarRocksSyncer:
    """MySQL → StarRocks 同步器"""

    def __init__(self):
        self.mysql_conf = MYSQL_CONF.copy()
        self.sr_conf = STARROCKS_CONF.copy()
        self.conf = SYNC_CONF.copy()

        self.session = requests.Session()
        self.session.should_strip_auth = lambda o, n: False

        # 位点文件
        self.state_file = Path(self.conf["state_file"])
        self.state_file.parent.mkdir(parents=True, exist_ok=True)

    # ---------- MySQL ----------
    def _get_mysql_conn(self):
        return pymysql.connect(**self.mysql_conf)

    def _get_columns(self, table: str) -> List[str]:
        """获取表字段列表"""
        conn = self._get_mysql_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(f"DESCRIBE {table}")
                return [row["Field"] for row in cur.fetchall()]
        finally:
            conn.close()

    def _fetch_rows(
        self,
        table: str,
        columns: List[str],
        where: str = "1=1",
        order_by: str = "id",
        limit: Optional[int] = None,
    ) -> List[Dict]:
        """分页读取 MySQL 数据"""
        sql = f"SELECT {', '.join(columns)} FROM {table} WHERE {where} ORDER BY {order_by}"
        if limit:
            sql += f" LIMIT {limit}"

        logger.info(f"MySQL SQL: {sql}")

        conn = self._get_mysql_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                rows = cur.fetchall()
                logger.info(f"MySQL 读取: {len(rows)} 行")
                return rows
        finally:
            conn.close()

    # ---------- 数据转换 ----------
    def _rows_to_csv_bytes(self, rows: List[Dict], columns: List[str]) -> bytes:
        """Dict 列表 → CSV bytes（可选 Gzip）"""
        buf = io.StringIO()
        writer = csv.writer(buf)
        for row in rows:
            values = [
                "\\N" if row.get(col) is None else str(row[col])
                for col in columns
            ]
            writer.writerow(values)

        raw = buf.getvalue().encode("utf-8")
        return gzip.compress(raw) if self.conf["compress"] else raw

    # ---------- StarRocks Stream Load ----------
    def _stream_load(
        self,
        sr_table: str,
        columns: List[str],
        data: bytes,
        label: str,
    ) -> Dict:
        """单次 Stream Load（带重试）"""
        url = (
            f"http://{self.sr_conf['http_host']}:{self.sr_conf['http_port']}"
            f"/api/{self.sr_conf['database']}/{sr_table}/_stream_load"
        )
        auth = (self.sr_conf["user"], self.sr_conf["password"])

        headers = {
            "Expect": "100-continue",
            "format": "csv",
            "column_separator": ",",
            "columns": ",".join(columns),
            "label": label,
            "max_filter_ratio": str(self.conf["max_filter_ratio"]),
            "Content-Type": "text/plain; charset=utf-8",
        }
        if self.conf["compress"]:
            headers["Content-Encoding"] = "gzip"

        for attempt in range(1, self.conf["max_retries"] + 1):
            try:
                logger.info(f"Stream Load [{attempt}/{self.conf['max_retries']}] label={label}")
                resp = self.session.put(
                    url, data=data, headers=headers, auth=auth, timeout=(30, 300)
                )
                result = resp.json()

                if result.get("Status") == "Success":
                    loaded = result.get("NumberLoadedRows", 0)
                    logger.info(f"✅ 成功: {loaded} 行, {result.get('LoadTimeMs', 0)}ms")
                    return {"ok": True, "rows": loaded, "detail": result}

                # Label 冲突 → 换 label 重试
                if "Label already used" in str(result):
                    label = f"{label}_retry{attempt}"
                    headers["label"] = label
                    logger.warning(f"⚠️ Label 冲突，重试: {label}")
                    continue

                # 可重试的错误
                logger.warning(f"⚠️ 失败: {result.get('Message', 'Unknown')}")

            except Exception as e:
                logger.error(f"❌ 异常: {e}")

            if attempt < self.conf["max_retries"]:
                backoff = self.conf["retry_delay"] * (2 ** (attempt - 1))
                logger.info(f"🔄 {backoff}s 后重试...")
                time.sleep(backoff)

        return {"ok": False, "rows": 0, "detail": {"Message": "Exceeded max retries"}}

    # ---------- 位点管理 ----------
    def _load_state(self) -> Dict:
        if self.state_file.exists():
            return json.loads(self.state_file.read_text(encoding="utf-8"))
        return {}

    def _save_state(self, table: str, last_time: str):
        state = self._load_state()
        state[table] = {
            "last_sync_time": last_time,
            "updated_at": datetime.now().isoformat(),
        }
        self.state_file.write_text(
            json.dumps(state, indent=2, ensure_ascii=False),
            encoding="utf-8"
        )
        logger.info(f"💾 位点已保存: {table} → {last_time}")

    def _get_last_sync_time(self, table: str) -> Optional[str]:
        state = self._load_state()
        if table in state:
            return state[table].get("last_sync_time")
        return None

    # ---------- 获取 StarRocks 最大时间 ----------
    def _get_sr_max_time(self, sr_table: str, time_col: str) -> Optional[str]:
        """通过 MySQL 协议查 SR 的最大时间"""
        try:
            conn = pymysql.connect(
                host=self.sr_conf["http_host"],
                port=9030,
                user=self.sr_conf["user"],
                password=self.sr_conf["password"],
                database=self.sr_conf["database"],
            )
            with conn.cursor() as cur:
                cur.execute(f"SELECT MAX(`{time_col}`) FROM `{sr_table}`")
                result = cur.fetchone()
                return result[0].strftime("%Y-%m-%d %H:%M:%S") if result and result[0] else None
        except Exception as e:
            logger.warning(f"无法获取 SR 最大时间: {e}")
            return None
        finally:
            if 'conn' in locals():
                conn.close()

    # ============================================================
    #  全量同步
    # ============================================================
    def full_sync(
        self,
        mysql_table: str,
        sr_table: Optional[str] = None,
        columns: Optional[List[str]] = None,
        where: str = "1=1",
    ):
        sr_table = sr_table or mysql_table
        columns = columns or self._get_columns(mysql_table)

        logger.info(f"🚀 开始全量同步: {mysql_table} → {sr_table}")
        logger.info(f"   列: {columns}")

        rows = self._fetch_rows(mysql_table, columns, where)
        if not rows:
            logger.info("⚠️ 无数据可同步")
            return

        total_rows = len(rows)
        total_loaded = 0
        start = time.time()

        batch_size = self.conf["batch_size"]
        batches = []

        for i in range(0, total_rows, batch_size):
            batch = rows[i:i + batch_size]
            label = f"full_{sr_table}_{datetime.now().strftime('%Y%m%d%H%M%S')}_{i // batch_size + 1}"
            data = self._rows_to_csv_bytes(batch, columns)
            batches.append((sr_table, columns, data, label, len(batch)))

        # 并发导入
        from concurrent.futures import ThreadPoolExecutor, as_completed

        with ThreadPoolExecutor(max_workers=self.conf["max_workers"]) as executor:
            futures = [
                executor.submit(self._stream_load, t, c, d, l)
                for t, c, d, l, _ in batches
            ]

            completed = 0
            for future in as_completed(futures):
                completed += 1
                result = future.result()
                total_loaded += result["rows"]
                progress = completed / len(batches) * 100
                logger.info(f"📊 进度: {completed}/{len(batches)} ({progress:.0f}%)")

        duration = time.time() - start
        rate = total_loaded / duration if duration > 0 else 0
        logger.info(
            f"✅ 全量同步完成: {total_loaded}/{total_rows} 行, "
            f"{duration:.1f}s, {rate:,.0f} 行/秒"
        )

    # ============================================================
    #  增量同步
    # ============================================================
    def incremental_sync(
        self,
        mysql_table: str,
        sr_table: Optional[str] = None,
        columns: Optional[List[str]] = None,
        time_column: str = "update_time",
    ):
        sr_table = sr_table or mysql_table
        columns = columns or self._get_columns(mysql_table)

        # 获取上次同步时间（优先用位点文件，其次查 SR）
        last_sync = self._get_last_sync_time(mysql_table)
        if last_sync is None:
            last_sync = self._get_sr_max_time(sr_table, time_column)
            if last_sync is None:
                logger.info("⚠️ 无上次同步记录，执行全量同步")
                self.full_sync(mysql_table, sr_table, columns)
                return

        where = f"`{time_column}` > '{last_sync}'"
        logger.info(f"🚀 增量同步: {mysql_table} → {sr_table}")
        logger.info(f"   条件: {where}")

        rows = self._fetch_rows(mysql_table, columns, where, order_by=time_column)
        if not rows:
            logger.info("⚠️ 无增量数据")
            return

        # 找到这批数据的最大时间
        max_time = max(r[time_column] for r in rows)
        max_time_str = max_time.strftime("%Y-%m-%d %H:%M:%S")

        # 分批导入
        total_loaded = 0
        batch_size = self.conf["batch_size"]

        for i in range(0, len(rows), batch_size):
            batch = rows[i:i + batch_size]
            label = f"incr_{sr_table}_{datetime.now().strftime('%Y%m%d%H%M%S')}_{i // batch_size + 1}"
            data = self._rows_to_csv_bytes(batch, columns)
            result = self._stream_load(sr_table, columns, data, label)
            total_loaded += result["rows"]

        # 保存位点
        self._save_state(mysql_table, max_time_str)

        logger.info(f"✅ 增量同步完成: {total_loaded} 行, 位点: {max_time_str}")


# ============================================================
#  CLI 入口
# ============================================================
def main():
    parser = argparse.ArgumentParser(
        description="MySQL → StarRocks 全量/增量同步工具"
    )
    parser.add_argument(
        "--mode",
        choices=["full", "incremental"],
        default="full",
        help="同步模式",
    )
    parser.add_argument("--table", required=True, help="MySQL 源表名")
    parser.add_argument("--sr-table", help="StarRocks 目标表（默认同表名）")
    parser.add_argument("--columns", help="列名列表（逗号分隔，默认自动读取）")
    parser.add_argument("--where", default="1=1", help="全量同步的 WHERE 条件")
    parser.add_argument("--time-column", default="update_time", help="增量时间字段")
    parser.add_argument("--batch-size", type=int, help="批次大小")
    parser.add_argument("--max-workers", type=int, help="并发线程数")
    parser.add_argument("--no-compress", action="store_true", help="关闭压缩")

    args = parser.parse_args()

    # 覆盖配置
    if args.batch_size:
        SYNC_CONF["batch_size"] = args.batch_size
    if args.max_workers:
        SYNC_CONF["max_workers"] = args.max_workers
    if args.no_compress:
        SYNC_CONF["compress"] = False

    syncer = StarRocksSyncer()

    columns = args.columns.split(",") if args.columns else None

    if args.mode == "full":
        syncer.full_sync(args.table, args.sr_table, columns, args.where)
    else:
        syncer.incremental_sync(args.table, args.sr_table, columns, args.time_column)


if __name__ == "__main__":
    main()