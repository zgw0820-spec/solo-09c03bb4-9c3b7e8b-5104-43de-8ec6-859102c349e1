"""FastAPI 演练页后端：MPTCP 双专线发送端。"""
from __future__ import annotations

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .engine import MptcpEngine

app = FastAPI(title="MPTCP 双专线发送端演练", version="1.0.0")
engine = MptcpEngine()


class WriteBody(BaseModel):
    size: int = Field(gt=0, le=32 * 1024, description="本次写入字节数")


class TcpAckBody(BaseModel):
    ack_no: int = Field(..., description="该子流 TCP 累积确认序号")


class DataAckBody(BaseModel):
    ack_dsn: int = Field(..., description="连接级 DATA_ACK 数据序号")


class ReconnectBody(BaseModel):
    new_iss: int | None = Field(None, description="可选：新 TCP 初始序号")


def _run(fn, *args):
    try:
        return fn(*args)
    except (ValueError, RuntimeError, KeyError) as exc:
        status = 404 if isinstance(exc, KeyError) else 400
        raise HTTPException(status_code=status, detail=str(exc)) from exc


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


app.mount("/static", StaticFiles(directory="app/static"), name="static")


@app.get("/")
def index():
    return FileResponse("app/static/index.html")
