"""FastAPI 演练页后端：MPTCP 双专线发送端。

两个相互独立的演练模式：
  * 单制品模式（``/``）：断流补发、两级确认；
  * 多制品分片复用模式（``/mp``）：多件大小悬殊制品共用一条连接，
    从空连接开始，应用层按片轮转分配 DSN。
"""
from __future__ import annotations

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .engine import MptcpEngine
from .multipart import MultipartEngine

app = FastAPI(title="MPTCP 双专线发送端演练", version="2.0.0")
engine = MptcpEngine()
mp_engine = MultipartEngine()

MAX_ARTIFACT = 16 * 1024 * 1024   # 单件制品上限（演练用，防止状态无限膨胀）


class WriteBody(BaseModel):
    size: int = Field(gt=0, le=32 * 1024, description="本次写入字节数")


class TcpAckBody(BaseModel):
    ack_no: int = Field(..., description="该子流 TCP 累积确认序号")


class DataAckBody(BaseModel):
    ack_dsn: int = Field(..., description="连接级 DATA_ACK 数据序号")


class ReconnectBody(BaseModel):
    new_iss: int | None = Field(None, description="可选：新 TCP 初始序号")


class ArtifactBody(BaseModel):
    name: str = Field(..., min_length=1, max_length=64,
                      description="制品名称（本轮内唯一）")
    size: int = Field(..., gt=0, le=MAX_ARTIFACT,
                      description="制品总字节数（可超过 32 KiB）")


def _run(fn, *args):
    try:
        return fn(*args)
    except (ValueError, RuntimeError, KeyError) as exc:
        status = 404 if isinstance(exc, KeyError) else 400
        raise HTTPException(status_code=status, detail=str(exc)) from exc


# ----------------------------------------------------------------------
# 单制品演练
# ----------------------------------------------------------------------
@app.get("/api/state")
def get_state():
    return engine.state()


@app.post("/api/write")
def write_artifact(body: WriteBody):
    return _run(engine.write, body.size)


@app.post("/api/subflow/{name}/disconnect")
def disconnect(name: str):
    return _run(engine.disconnect, name.upper())


@app.post("/api/subflow/{name}/reconnect")
def reconnect(name: str, body: ReconnectBody):
    return _run(engine.reconnect, name.upper(), body.new_iss)


@app.post("/api/subflow/{name}/tcp-ack")
def tcp_ack(name: str, body: TcpAckBody):
    return _run(engine.tcp_ack, name.upper(), body.ack_no)


@app.post("/api/data-ack")
def data_ack(body: DataAckBody):
    return _run(engine.data_ack, body.ack_dsn)


@app.post("/api/reset")
def reset():
    return engine.reset()


# ----------------------------------------------------------------------
# 多制品分片复用演练
# ----------------------------------------------------------------------
@app.get("/api/mp/state")
def mp_state():
    return mp_engine.state()


@app.post("/api/mp/artifacts")
def mp_register_artifact(body: ArtifactBody):
    return _run(mp_engine.register_artifact, body.name, body.size)


@app.post("/api/mp/subflow/{name}/tcp-ack")
def mp_tcp_ack(name: str, body: TcpAckBody):
    return _run(mp_engine.tcp_ack, name.upper(), body.ack_no)


@app.post("/api/mp/data-ack")
def mp_data_ack(body: DataAckBody):
    return _run(mp_engine.data_ack, body.ack_dsn)


@app.post("/api/mp/reset")
def mp_reset():
    return mp_engine.reset()


app.mount("/static", StaticFiles(directory="app/static"), name="static")


@app.get("/")
def index():
    return FileResponse("app/static/index.html")


@app.get("/mp")
def multipart_index():
    return FileResponse("app/static/multipart.html")
