"""
sales_order 表压测数据生成器
用法：
    python generate_sales_order_data.py [行数] [输出文件]

示例：
    python generate_sales_order_data.py 100000 data/sales_order_100k.csv
"""

import sys
import random
import datetime
from pathlib import Path

from utils.get_project_root import get_dir_root, root_dir

# ========== 配置区 ==========
REGIONS = ["Huadong", "Huabei", "Huanan", "Xinan", "Zhongbu", "Xibei"]
ORDER_PREFIX = "ORD"

# 每个月的天数分布（用于随机日期）
MONTH_DAYS = {
    1: 31, 2: 28, 3: 31, 4: 30, 5: 31, 6: 30,
    7: 31, 8: 31, 9: 30, 10: 31, 11: 30, 12: 31,
}

# GMV 范围（元）
GMV_MIN = 10.00
GMV_MAX = 50000.00

# ========== 核心逻辑 ==========


def generate_row(row_id: int, year: int = 2025) -> str:
    """
    生成一行 CSV 数据
    """
    # order_no: ORD + 日期 + 6位序号
    month = random.randint(1, 12)
    day = random.randint(1, MONTH_DAYS[month])
    date_str = f"{year}-{month:02d}-{day:02d}"

    # 时间部分
    hour = random.randint(0, 23)
    minute = random.randint(0, 59)
    second = random.randint(0, 59)
    datetime_str = f"{date_str} {hour:02d}:{minute:02d}:{second:02d}"

    order_no = f"{ORDER_PREFIX}{year}{month:02d}{day:02d}{row_id:06d}"
    region = random.choice(REGIONS)
    gmv = round(random.uniform(GMV_MIN, GMV_MAX), 2)

    return f"{row_id},{order_no},{region},{gmv},{date_str},{datetime_str}"


def generate_data(total_rows: int, output_path: Path, batch_size: int = 10000):
    """
    分批写入，避免占用过多内存
    """
    output_path.parent.mkdir(parents=True, exist_ok=True)

    print(f"🚀 开始生成 {total_rows:,} 行数据...")
    print(f"📁 输出文件: {output_path}")
    print(f"📦 批次大小: {batch_size:,}")

    start_time = datetime.datetime.now()

    with open(output_path, "w", newline="", encoding="utf-8") as f:
        # 写 header
        f.write("id,order_no,region,gmv,order_date,create_time\n")

        for batch_start in range(0, total_rows, batch_size):
            batch_end = min(batch_start + batch_size, total_rows)
            lines = []

            for i in range(batch_start + 1, batch_end + 1):
                lines.append(generate_row(i))

            f.write("\n".join(lines) + "\n")

            progress = batch_end / total_rows * 100
            elapsed = (datetime.datetime.now() - start_time).total_seconds()
            rows_per_sec = batch_end / elapsed if elapsed > 0 else 0
            print(
                f"  ⏳ 进度: {batch_end:,}/{total_rows:,} "
                f"({progress:.1f}%) | "
                f"速度: {rows_per_sec:,.0f} 行/秒 | "
                f"已用: {elapsed:.1f}s"
            )

    total_time = (datetime.datetime.now() - start_time).total_seconds()
    file_size_mb = output_path.stat().st_size / (1024 * 1024)

    print(f"\n✅ 生成完成！")
    print(f"   - 总行数: {total_rows:,}")
    print(f"   - 文件大小: {file_size_mb:.2f} MB")
    print(f"   - 总耗时: {total_time:.2f} 秒")
    print(f"   - 平均速度: {total_rows / total_time:,.0f} 行/秒")


# ========== 入口 ==========

if __name__ == "__main__":
    # 默认参数
    total_rows = 100_000
    root_dir = get_dir_root()
    output_path = root_dir /"data/sales_order_100k.csv"

    # 从命令行读取参数
    if len(sys.argv) >= 2:
        try:
            total_rows = int(sys.argv[1])
        except ValueError:
            print(f"❌ 无效行数: {sys.argv[1]}")
            sys.exit(1)

    if len(sys.argv) >= 3:
        output_path = root_dir /"data"/Path(sys.argv[2])

    # 参数校验
    if total_rows <= 0:
        print("❌ 行数必须大于 0")
        sys.exit(1)

    if total_rows > 50_000_000:
        print("⚠️ 警告: 超过 5000 万行，可能需要很长时间")

    generate_data(total_rows, output_path)