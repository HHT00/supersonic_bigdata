import requests
import sys


def stream_load():
    # 1. 配置 StarRocks 连接信息和导入参数
    url = "http://localhost:8030/api/demo/sales_order/_stream_load"
    username = "root"
    password = ""  # 如果有密码，请在此处填写

    # 2. 准备本地 CSV 文件路径
    file_path = "data/test_data.csv"  # 请确保该文件路径真实存在

    # 3. 设置请求头 (Headers)
    headers = {
        "Expect": "100-continue",
        "column_separator": ",",
        "columns": "id,order_no,region,gmv,order_date,create_time",
        "label": "sales_order_import_py_001",  # 唯一标识符，重复导入相同label会报错
        "format": "csv"  # 显式指定文件格式
    }

    print(f"🚀 正在尝试导入文件: {file_path} ...")

    try:
        # 4. 发起 PUT 请求 (Stream Load 必须使用 PUT 方法)
        # 使用 with 打开文件，确保大文件也能被安全地流式传输
        with open(file_path, 'rb') as f:
            response = requests.put(
                url=url,
                headers=headers,
                auth=(username, password),  # 自动处理 Basic Auth 认证
                data=f
            )

        # 5. 解析 StarRocks 返回的 JSON 结果
        result = response.json()

        # 6. 根据返回状态判断导入是否成功
        if result.get("Status") == "Success":
            print("✅ 导入成功！")
            print(f"   - 成功加载行数: {result.get('NumberLoadedRows')}")
            print(f"   - 过滤行数: {result.get('NumberFilteredRows')}")
            print(f"   - 任务ID (Label): {result.get('Label')}")
        else:
            print("❌ 导入失败！")
            print(f"   - 错误信息: {result.get('Message')}")
            # 如果失败，建议去 StarRocks 执行 SHOW LOAD WHERE LABEL = 'xxx' 查看详细错误
            print(f"   - 建议执行: SHOW LOAD WHERE LABEL = '{result.get('Label')}';")

    except FileNotFoundError:
        print(f"❌ 错误：找不到文件 '{file_path}'，请检查文件路径是否正确。")
    except Exception as e:
        print(f"❌ 发生未知异常: {e}")


if __name__ == "__main__":
    stream_load()