import csv
import pymysql
import pathlib

# 数据库连接配置
db_config = {
    'host': 'localhost',
    'port': 3306,
    'user': 'root',
    'password': 'supersonic',
    'database': 'biz_db',
    'charset': 'utf8mb4',
    "cursorclass": pymysql.cursors.DictCursor,
}

# 获取CSV文件所在的文件夹路径
csv_file_dir = pathlib.Path("C:/Users/86193/Desktop/data").absolute()

# 平台名称与对应表ID的映射
platform_map = {'淘宝': 1, '京东': 2, '拼多多': 3, '天猫': 4, '1688': 5, '苏宁易购': 6, 'ecommerce_data': 7}

# 提前初始化变量，防止 finally 块报错
conn = None
cursor = None

try:
    # 1. 建立数据库连接
    print("正在连接数据库...")
    conn = pymysql.connect(**db_config)
    cursor = conn.cursor()

    # 2. 遍历平台字典，动态处理每个CSV文件
    for platform_name, table_id in platform_map.items():
        # 动态拼接表名，例如：fact_trade1, fact_trade2...
        table_name = f"fact_trade{table_id}"
        print(f"\n>>> 正在处理平台：{platform_name}，目标表：{table_name}")

        # 动态获取当前表的字段结构
        cursor.execute(f"DESC {table_name}")
        db_columns = [row['Field'] for row in cursor.fetchall()]
        expected_col_count = len(db_columns)

        # 动态拼接CSV文件路径，例如：C:/.../data/淘宝.csv
        csv_file_path = csv_file_dir / f"{platform_name}.csv"

        # 检查文件是否存在，防止报错
        if not csv_file_path.exists():
            print(f"警告：文件 {csv_file_path} 不存在，已跳过。")
            continue

        with open(csv_file_path, 'r', encoding='utf-8-sig') as csvfile:
            csv_reader = csv.reader(csvfile)
            try:
                header = next(csv_reader)  # 读取第一行作为表头
            except StopIteration:
                print(f"警告：文件 {platform_name}.csv 为空，已跳过。")
                continue

            print(f"检测到CSV表头: {header}")

            # 3. 构建SQL插入语句 (核心修改：使用动态的 table_name)
            columns_str = ", ".join(db_columns)
            placeholders = ", ".join([f"%({col})s" for col in db_columns])
            insert_query = f"INSERT INTO {table_name} ({columns_str}) VALUES ({placeholders})"

            # 4. 批量执行插入
            print("开始执行批量插入...")
            batch_size = 1000
            batch = []
            count = 0

            for row in csv_reader:
                # 跳过空行
                if not any(row):
                    continue

                # 严格校验列数
                if len(row) != expected_col_count:
                    continue

                # 打包成字典
                row_dict = dict(zip(db_columns, row))

                # 【注意】这里将变量名改为 field，防止和外层的 platform_name 冲突
                for field in row_dict:
                    if row_dict[field] == '':
                        row_dict[field] = None

                batch.append(row_dict)

                if len(batch) >= batch_size:
                    cursor.executemany(insert_query, batch)
                    conn.commit()
                    count += len(batch)
                    print(f"  已成功插入 {count} 条记录 (批量提交)")
                    batch = []

            # 插入剩余的记录
            if batch:
                cursor.executemany(insert_query, batch)
                conn.commit()
                count += len(batch)

            print(f"平台 {platform_name} 数据导入完成！总计成功插入 {count} 条记录。")

except Exception as e:
    print(f"数据库操作发生严重错误: {e}")
    if conn:
        conn.rollback()

finally:
    # 5. 安全关闭连接 (增加了对象存在性判断)
    if cursor:
        cursor.close()
    if conn and conn.open:
        conn.close()
        print("数据库连接已安全关闭。")