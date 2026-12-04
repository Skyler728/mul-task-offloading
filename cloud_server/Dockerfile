# 云服务器节点最小镜像：集群状态汇聚 + 高算力过载卸载执行服务。
# 仅使用 Python 标准库，与宿主机进程模式共用同一份 app.py。
FROM python:3.11-slim
WORKDIR /app
COPY app.py .
EXPOSE 8000
CMD ["python", "app.py"]
