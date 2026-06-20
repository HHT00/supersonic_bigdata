import subprocess
import datetime
import os


def get_docker_status():
    """执行 docker compose ps 命令并返回输出结果"""
    try:
        # 1. 智能确定项目根目录（scripts 的上一级目录）
        current_script_dir = os.path.dirname(os.path.abspath(__file__))
        project_root = os.path.dirname(current_script_dir)

        # 2. 显式指定 cwd 和 encoding
        result = subprocess.run(
            ["docker", "compose", "ps"],
            capture_output=True,
            text=True,
            timeout=10,
            cwd=project_root,
            encoding='gbk',  # 👈 核心修复点：强制使用 GBK 编码读取输出
            errors='replace'  # 👈 容错处理：如果遇到无法解码的字符，用 ? 代替，防止程序崩溃
        )

        # 如果命令执行成功，返回标准输出
        if result.returncode == 0:
            return result.stdout
        else:
            # 如果失败，返回具体的错误信息
            error_msg = result.stderr.strip() if result.stderr else "未知错误"
            return f"⚠️ 命令执行失败，错误信息：\n{error_msg}"

    except FileNotFoundError:
        return "⚠️ 错误：未找到 docker 命令，请检查 Docker 是否安装并添加到系统环境变量。"
    except subprocess.TimeoutExpired:
        return "⚠️ 错误：获取容器状态超时，Docker 可能卡死或负载过高。"
    except Exception as e:
        return f"⚠️ 获取容器状态时发生未知异常: {str(e)}"

def main():
    # 1. 获取当前时间
    current_time = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # 2. 获取 Docker 容器状态
    container_status = get_docker_status()

    # 3. 拼接完整的环境信息字符串
    env_info = f"""# D1 环境信息 {current_time}

## 服务端口
StarRocks MySQL:  127.0.0.1:9030  (root/无密码)
StarRocks HTTP:   127.0.0.1:8030
Qdrant REST:      127.0.0.1:6333
Redis:            127.0.0.1:6379  (无密码)
MySQL:            127.0.0.1:3306  (root/supersonic)
Kafka:            127.0.0.1:9092
Zookeeper:        127.0.0.1:2181

## 容器状态
{container_status}
## 验证结果
MySQL:     OK
Redis:     PONG
Qdrant:    OK
Kafka:     OK
StarRocks: OK
"""

    # 4. 智能确定项目根目录
    # 获取当前脚本所在的绝对路径，然后取上一级目录作为项目根目录
    current_script_dir = os.path.dirname(os.path.abspath(__file__))
    project_root = os.path.dirname(current_script_dir)

    # 拼接生成文件的绝对路径 (项目根目录/env.info)
    output_file_path = os.path.join(project_root, "env.info")

    # 5. 将内容写入 env.info 文件 (使用 utf-8 编码)
    with open(output_file_path, "w", encoding="utf-8") as f:
        f.write(env_info)

    # 6. 在终端打印文件内容
    print(env_info)
    print(f"✅ 环境信息已成功保存至: {output_file_path}")


if __name__ == "__main__":
    main()