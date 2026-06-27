
import io
import gzip
import json
import logging
import sys
import time
from datetime import datetime, date
from pathlib import Path
from typing import List, Dict, Any, Optional,Generator
from decimal import Decimal

import pymysql
import requests

#mysql配置

MYSQL_CONF = {
    "host": "mysql",
    "port": 3306,
    "user": "root",
    "password": "supersonic",
    "database": "biz_db",
    "charset": "utf8mb4",
    "cursorclass": pymysql.cursors.SSDictCursor,
}

#starrocks配置
STARROCKS_CONF = {
    "http_host": "sr",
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

# 平台名称与对应表ID的映射
platform_map = {'fact_trade1': 1, 'fact_trade2': 2, 'fact_trade3': 3, 'fact_trade4': 4, 'fact_trade5': 5, 'fact_trade6': 6, 'fact_trade7': 7}

#表格白名单
ALLOWED_TABLES =['fact_trade1','fact_trade2','fact_trade3','fact_trade4','fact_trade5','fact_trade6','fact_trade7']
ALLOWED_COLUMNS = ['user_id', 'user_name','product_id', 'product_name', 'category', 'price', 'buy_time','quantity','amount','user_city','user_gender','user_age']



class mysql_to_StarRocks():

    def __init__(self):
        self.mysql_config = MYSQL_CONF.copy()
        self.sr_conf = STARROCKS_CONF.copy()
        self.conf = SYNC_CONF.copy()

        self.session = requests.Session()
        self.session.should_strip_auth = lambda o, n: False

        # 位点文件
        self.state_file = Path(self.conf["state_file"])
        self.state_file.parent.mkdir(parents=True, exist_ok=True)

    def get_mysql_client(self,conf):
        return pymysql.connect(**conf)

    def get_row_names(self, table: str, conn: Optional[pymysql.connections.Connection] = None) -> List[str]:
        if table not in ALLOWED_TABLES:
            raise ValueError(f"table {table} is not allowed")

        # 如果未传入连接，则创建新连接
        should_close = False
        if conn is None:
            conn = pymysql.connect(**self.mysql_config)
            should_close = True  # 标记该连接是由本方法内部创建的

        try:
            with conn.cursor() as cursor:
                cursor.execute(f"DESCRIBE {table}")
                return [row['Field'] for row in cursor.fetchall()]
        finally:
            if should_close and conn:  # 只有当连接是内部创建时，才进行关闭操作
                conn.close()

    def _stream_rows(self,table:str,columns:List[str],platform_id:int,where:str="1=1",last_id:int =0,batch_size:int = 1000)->Generator[Dict[str,Any],None,None]:
        """" 分批读取mysql数据,table是表名，columns是表格里的字段集合，batch_size是一次取多少数据"""
        if table not in ALLOWED_TABLES:
            raise ValueError(f"table {table} is not allowed")
        invaild_columns = set(columns) - set(ALLOWED_COLUMNS)
        if invaild_columns:
            raise ValueError(f"columns {invaild_columns} are not allowed")
        sql=(
            f"SELECT {platform_id} as 'platform_id',{','.join(columns)} "
            f"FROM {table} "
            f"WHERE {where} "
        )
        print(f"MYSQL query:{sql}")
        with pymysql.connect(**self.mysql_config) as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql)
                while True:

                    rows = cursor.fetchmany(batch_size)
                    if not rows:
                        break
                    yield rows


    def _rows_to_json_bytes(self, rows: List[Dict], columns: List[str]) -> bytes:
        buf = io.StringIO()
        for row in rows:
            obj = {}
            for col in columns:
                val = row.get(col)
                if val is None:
                    obj[col] = None
                elif isinstance(val, (datetime, date)):
                    obj[col] = val.isoformat()
                elif isinstance(val, Decimal):
                    obj[col] = str(val)
                else:
                    obj[col] = val
            buf.write(json.dumps(obj, ensure_ascii=False))
            buf.write('\n')
        raw = buf.getvalue().encode('utf-8')
        print(raw)
        if self.conf["compress"]:
            return gzip.compress(raw)
        return raw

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
            "format": "json",               # 改为 json
            # "strip_outer_array": "true",
            "label": label,
            "max_filter_ratio": str(self.conf["max_filter_ratio"]),
            "Content-Type": "application/json; charset=utf-8",
            "Content-Length":str(len(data))
        }
        if self.conf["compress"]:
            headers["Content-Encoding"] = "gzip"
        logger.info(f"请求头: {headers}")
        for attempt in range(1, self.conf["max_retries"] + 1):
            try:
                logger.info(f"Stream Load [{attempt}/{self.conf['max_retries']}] label={label}")
                resp = self.session.put(
                    url, data=data, headers=headers, auth=auth,
                    timeout=(30, 300), allow_redirects=False
                )

                # 处理 307 重定向
                if resp.status_code == 307:
                    location = resp.headers.get('Location')
                    if location:
                        # 将 location 中的 127.0.0.1 替换为真正的服务名
                        location = location.replace('127.0.0.1', self.sr_conf['http_host'])
                        logger.info(f"跟随重定向到: {location}")
                        # 向真正的 BE 发送请求
                        resp = self.session.put(
                            location, data=data, headers=headers, auth=auth,
                            timeout=(30, 300)
                        )
                    else:
                        logger.error("重定向响应缺少 Location 头")
                        return {"ok": False, "rows": 0, "detail": {"Message": "No Location header"}}

                # 打印响应状态码和响应头
                logger.info(f"响应状态码: {resp.status_code}")
                logger.info(f"响应头: {dict(resp.headers)}")
                result = resp.json()
                logger.error(f"完整响应: {result}")  # 新增
                try:
                    error_resp = requests.get(result['ErrorURL'])
                    error_content = error_resp.content.decode('gbk', errors='ignore')
                    logger.error(f"详细错误内容: {error_content}")
                except Exception as e:
                    logger.error(f"获取错误日志失败: {e}")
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


if __name__ == '__main__':
    db1 = mysql_to_StarRocks()
    # db1.conf["compress"] = False
    for tablename in ALLOWED_TABLES:
        columns = db1.get_row_names(tablename)

        for i, rows in enumerate(db1._stream_rows(tablename, columns,platform_map[tablename])):
            columns = ['platform_id'] + columns
            label = f"ddd001_{i}_{int(time.time_ns())}"
            json_bytes = db1._rows_to_json_bytes(rows, columns)
            print(json_bytes)

            result = db1._stream_load(
                "fact_trade",
                columns,
                json_bytes,
                label
            )

            print(result)