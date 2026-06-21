import time
import requests


from utils.get_project_root import get_dir_root


def stream_load():
    url = "http://127.0.0.1:8030/api/demo/sales_order/_stream_load"

    username = "load_user"
    password = "load123"

    root_dir = get_dir_root()
    file_path = root_dir / "data" / "test_data.csv"

    label = f"sales_order_py_{int(time.time())}"

    headers = {
        "Expect": "100-continue",
        "format": "csv",
        "column_separator": ",",
        "skip_header": "1",
        "label": label,
        "columns": "id,order_no,region,gmv,order_date,create_time",
        "Content-Type": "text/plain; charset=utf-8",
    }

    print(f"🚀 正在导入: {file_path}")

    session = requests.Session()
    # ✅ 官方写法：防止 FE 重定向到 BE 时丢失 Authorization
    session.should_strip_auth = lambda old_url, new_url: False

    try:
        with open(file_path, "rb") as f:
            resp = session.put(
                url,
                headers=headers,
                auth=(username, password),
                data=f,
                timeout=(5, 60),
            )

        print("HTTP:", resp.status_code)
        print("Body:", resp.text)

        result = resp.json()

        if result.get("Status") == "Success":
            print("✅ 导入成功")
            print("Rows:", result.get("NumberLoadedRows"))
        else:
            print("❌ 导入失败")
            print("Msg :", result.get("Message"))

    except FileNotFoundError:
        print("❌ 文件不存在")
    except Exception as e:
        print("❌ 异常:", e)


if __name__ == "__main__":
    stream_load()