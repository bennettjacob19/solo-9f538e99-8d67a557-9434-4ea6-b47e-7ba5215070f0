# RTP 返送丢包按时交付测试平台

用真实 UDP 链路验证「RTP 返送（反馈 + 修复）在丢包/延迟后能否按时按序交付」。
FastAPI 提供 `/docs`（Swagger）与一个浏览器表单页 `/`，故障参数只下发给中间
转发端，发送端与接收端均无故障视角。

## 架构

```
            媒体 (RTP, UDP)                 媒体 (RTP, UDP)
  发送端  ───────────────────►  故障注入转发端  ───────────────────►  接收端
    ▲                                   │                                 │
    │            反馈 (NACK, UDP)       ▼                                 │
    └───────────────────────────────────┴─────────────────────────────────┘
```

- `app/sender.py`：按 20ms 节拍发送两组各四包原包；NACK 模式只在收到反馈时
  重传，RED 模式每组主动发一个 XOR 冗余包。每组额外媒体包（重传或冗余）至多 1 个。
- `app/proxy.py`：**唯一**持有故障表（按原包序号丢弃/加延迟）的组件；转发反馈
  包时加固定单程 20ms，转发修复包（PT=97/98）时加固定单程 20ms，修复包不查故障表。
- `app/receiver.py`：真实检测丢包（收包见空洞立即 NACK；末包丢失由检测定时器
  发现），按组按序交付：包齐即交，到 150ms 截止仍缺则标缺号继续；已交付组不被
  迟到包补写；全部序号运算支持 16 位回绕。
- `app/rtp.py`：RTP（PT=96 原包 / 97 重传 / 98 冗余）、自定义 NACK 编解码，以及
  两条链路上各至多一个的收尾控制包（`CTRLM` 媒体链路、`CTRLF` 反馈链路）。
- `app/runner.py`：编排一次完整测试，以 SSE 流式返回全部事件和结尾统计；结束时
  机由收发进度（`drained`）驱动，而非固定时长。

## 交付规则（对应需求）

- 连发两组等长 RTP 媒体包，每组 4 包，原包间隔 20ms。
- 修复包、反馈包单程各延迟 20ms（由转发端施加）。
- 每组最多 1 个额外媒体包，重传与冗余共用预算。
- 每组至多丢 1 个原包、其余原包延迟不超过 20ms 时，从本组首包计划发出起
  150ms 内原样交齐（API 校验强制该故障约束）。
- 按组按序：轮到本组且四槽齐全立即交付；截止仍缺则在交付事件中给 `missing_seqs`
  并继续下一组；迟到包只产生 `late_packet_ignored` 事件，绝不回写已交付组。

## 结束规则（按实际收发进度收尾）

两组都交付（含截止标缺交付）后，计划内的原包/冗余包仍按原节拍发完，随后按
下面的顺序收尾，全部为真实 UDP：

1. 接收端在最后一组成交时向反馈链路发出收尾控制包 `CTRLF`；
2. 转发端把 `CTRLF` 扣住，直到本链路所有已调度的延迟转发（NACK）都发出——
   因此发送端一定先处理完所有在途 NACK 及其触发的补包，再看到收尾包；
3. 发送端确认计划内发包窗口已结束（再留 10ms 余量），向媒体链路发出收尾控制包
   `CTRLM`；
4. 转发端同样把 `CTRLM` 扣住，直到所有延迟媒体（含故障表里的长延迟原包、修复包）
   都转发完毕；
5. 接收端处理完队列中所有在途报文（迟到包照常记录）后收到 `CTRLM`，置
   `drained`，编排器立即发出 `run_finished` 结束统计。

两条 UDP 链路各最多加发 1 个收尾控制包，实发个数在 `run_finished` 的
`closing_control_packets_sent` 中单列（media / feedback / total）。若接收端始终
无法两组成交，仍有基于截止时间的兜底上限（`ended_by: "deadline"`），正常路径
为 `ended_by: "drained"`。

## 启动

### docker compose

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/  或 http://localhost:8000/docs
```

容器内所有测试 UDP 套接字均建立在 loopback 上，仅需发布 8000 HTTP 端口。

### 本地（无容器）

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 运行测试

`POST /run`，请求体示例（起始序号 65533，触发 65535→0 回绕）：

```json
{
  "start_seq": 65533,
  "repair_mode": "nack",
  "faults": [
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": true,  "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": false, "delay_ms": 0},
    {"drop": true,  "delay_ms": 0}
  ]
}
```

响应为 `text/event-stream`，事件类型：`run_started`、`packet_sent`、
`original_received`、`nack_sent`、`retx_received`、`fec_received`、
`fec_recovered`、`nack_ignored`、`group_delivered`、`late_packet_ignored`、
`run_finished`（含实发修复包/反馈包统计、结束方式与收尾控制包实发个数）、
`stream_end`。入参与事件字段保持向后兼容，`run_finished` 只新增字段。

`tests/` 内置八个场景：

| 文件 | 场景 |
| --- | --- |
| `scenario_a_last_packet_loss.json` | 两组末包均丢失（回绕），NACK 重传，150ms 内交齐 |
| `scenario_b_timeout_late.json` | 一组预算耗尽后超时标缺，迟到包不补写 |
| `scenario_c_no_fault.json` | 无故障基线，零修复零反馈 |
| `scenario_d_red.json` | XOR 冗余恢复（RED） |
| `scenario_e_delay20.json` | 7 包各延迟 20ms 边界 + 1 丢包重传 |
| `scenario_f_drop_10s.json` | 两组各同时丢末包，唯一的 10s 延迟设在其中一包上（延迟不生效） |
| `scenario_g_late_10s.json` | 同 F 但取消丢弃，保留 10s 延迟：结束前实收并记录迟到原包 |
| `scenario_h_feedback_after_delivery.json` | 两组成交后仍有 NACK 在途，补包走完 UDP 路径并记录为迟到 |

命令行客户端：

```bash
python3 scripts/run_client.py tests/scenario_a_last_packet_loss.json
```

## 实测结果摘要（本机 loopback）

- 场景 A：两组分别在约 133ms / 212ms（截止 150ms / 230ms，相对各组首包）
  原样交齐；NACK→重传单程往返约 40ms；序号 65535→0 回绕正确；两组成交后约
  20ms 内（媒体收尾包走完并处理完在途补包）收到结束统计，`ended_by=drained`。
- 场景 B：缺号组在 230ms 截止标缺 `seq=4` 交付，300ms 延迟原包于约 442ms
  到达被记为 `late_packet_ignored`，已交付内容不补写；第二个 NACK 因每组
  额外包预算耗尽被拒（`nack_ignored_budget=1`）；结束统计在迟到包处理之后
  才发出（约 443ms），早于旧的固定 740ms 窗口。
- 场景 C/D/E：基线零修复、RED 两组均靠 FEC 恢复、20ms 延迟边界全部按时交齐。
- 场景 F（丢弃 + 唯一 10s 延迟）：两包被丢弃，10s 延迟随丢弃不生效；两组分别
  于约 134ms / 213ms 靠 NACK 补包交齐，HTTP 请求全程约 0.45s（远小于 1s），
  `late_packets_ignored=0`。
- 场景 G（取消丢弃、保留 10s 延迟）：两组成交结果与 F 相同（原包补位不覆盖），
  10s 延迟原包在约 10142ms 到达，先记 `late_packet_ignored`（`late_originals_received=1`）
  再发结束统计，全程约 10.4s；证明结束统计会等该迟到包实收完成。
- 场景 H（组交付后反馈在途）：组 1 末包延迟 40ms，检测计时器在 170ms 先发
  NACK，原包 182ms 到、组 1 完整交付；在途 NACK 于约 190ms 到达发送端并触发
  补包，补包约 213ms 到达已交付组，记为 `late_packet_ignored`
  （`late_retransmissions_received=1`），随后才结束；两组交付结果不变。
- 收尾控制包：以上所有场景 `closing_control_packets_sent={media:1, feedback:1,
  total:2}`，每条 UDP 链路恰好 1 个。
- 同一场景连跑多轮、六个场景 6 并发（18 次）运行结果一致，全部 `drained`
  结束，无任务/套接字泄漏。
